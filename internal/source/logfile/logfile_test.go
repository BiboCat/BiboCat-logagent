package logfile

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logagent/internal/source"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func appendFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer f.Close()
	if _, err := f.WriteString(content); err != nil {
		t.Fatalf("WriteString: %v", err)
	}
}

func resumeCursor(t *testing.T, cur source.Cursor) cursorState {
	t.Helper()
	var cs cursorState
	if err := json.Unmarshal([]byte(cur), &cs); err != nil {
		t.Fatalf("解析游标失败：%v", err)
	}
	return cs
}

// TestNextOnlyReturnsCompleteRecords 是本案最重要的一条回归测试。
//
// 它锁定了一个真实发生过的数据丢失 bug：源端"读到多少就推进多少"，
// 导致持久化游标落在半条记录之后。重启时从那里 seek，那半条记录的
// 前半段就永久丢失。
//
// 正确行为：只推进到最后一个换行符，多余字节退回文件。
func TestNextOnlyReturnsCompleteRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "aaa\nbbb\npar")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	data, cur, err := s.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(data) != "aaa\nbbb\n" {
		t.Fatalf("data = %q，期望 \"aaa\\nbbb\\n\"：半条记录绝不能返回", data)
	}

	cs := resumeCursor(t, cur)
	if cs.Offset != 8 {
		t.Fatalf("游标 offset = %d，期望 8（正好落在记录边界上）", cs.Offset)
	}

	// 剩下的 "par" 没有换行，不应返回数据——应该安静等待。
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	data2, _, err2 := s.Next(ctx)
	if len(data2) != 0 {
		t.Fatalf("不应返回未完成的记录，实际返回 %q", data2)
	}
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("期望等待到超时，实际 %v", err2)
	}

	// 写入方补上剩余部分后，应能读到完整记录。
	appendFile(t, path, "tial\n")
	data3, _, err3 := s.Next(context.Background())
	if err3 != nil {
		t.Fatalf("Next: %v", err3)
	}
	if string(data3) != "partial\n" {
		t.Fatalf("data = %q，期望 \"partial\\n\"", data3)
	}
}

// TestResumeContinuesFromCursor 验证"进程重启后续读"不重不漏。
func TestResumeContinuesFromCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "l1\nl2\nl3\n")

	s1, err := New("inst", path, time.Millisecond, 4, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s1.Close() }()

	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	d1, c1, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(d1) != "l1\n" {
		t.Fatalf("第一段 = %q，期望 \"l1\\n\"", d1)
	}

	// 模拟进程重启：新建 Source，用持久化的游标恢复。
	s2, err := New("inst", path, time.Millisecond, 4, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s2.Close() }()

	if err := s2.Resume(c1); err != nil {
		t.Fatalf("重启后 Resume: %v", err)
	}
	d2, _, err := s2.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(d2) != "l2\n" {
		t.Fatalf("重启后应从 l2 继续，实际读到 %q", d2)
	}
}

// TestResumeDetectsTruncation 验证 copytruncate 轮转会被识别为 ErrTruncated。
func TestResumeDetectsTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "aaaa\nbbbb\n")

	s, err := New("inst", path, 5*time.Millisecond, 16*1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	_, cur, err := s.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if cs := resumeCursor(t, cur); cs.Offset != 10 {
		t.Fatalf("游标 offset = %d，期望 10", cs.Offset)
	}

	// 文件被 copytruncate 到更短
	writeFile(t, path, "a\n")

	s2, err := New("inst", path, 5*time.Millisecond, 16*1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s2.Close() }()

	err = s2.Resume(cur)
	if !errors.Is(err, source.ErrTruncated) {
		t.Fatalf("期望 ErrTruncated，实际 %v", err)
	}
}

// TestNextWaitsWhenNoBoundary 验证空文件和"只有半行"的文件不会产出数据。
func TestNextWaitsWhenNoBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if data, _, err := s.Next(ctx); len(data) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("空文件不应产出数据，得到 data=%q err=%v", data, err)
	}
}

// TestOversizedLineIsAnError 验证超长行会被明确报错，而不是无限吃内存。
func TestOversizedLineIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	// 64 字节，没有任何换行
	writeFile(t, path, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")

	const maxLine = 16
	s, err := New("inst", path, time.Millisecond, 8, maxLine)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	_, _, err = s.Next(context.Background())
	if !errors.Is(err, source.ErrLineTooLong) {
		t.Fatalf("期望 ErrLineTooLong，实际 %v", err)
	}
}

// TestRestartAfterEmptyFileKeepsCursor 锁定计划外 P0：
//
// agent 在空文件上启动时，不能把“空内容”当成文件指纹。否则文件写入后
// 重启，head 比较必然失败，epoch++ 导致整文件重读（重复且键变了）。
func TestRestartAfterEmptyFileKeepsCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	s1, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s1.Close()
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	appendFile(t, path, "first line\n")
	data, cur, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(data) != "first line\n" {
		t.Fatalf("data = %q", data)
	}

	// 重启：文件已从 0 字节长到 11 字节，但前 11 字节没变。
	s2, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cur); err != nil {
		t.Fatalf("空文件启动后重启不应要求 epoch++，实际 %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, _, err := s2.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("没有新数据时应等待到超时，实际 %v", err)
	}
}

// TestRestartAfterShortPrefixGrowth 验证短文件长到 64 字节以上后，
// 旧前缀仍然能匹配。
func TestRestartAfterShortPrefixGrowth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "one\n")

	s1, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s1.Close()
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, cur, err := s1.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	} else {
		appendFile(t, path, strings.Repeat("x", 100)+"\n")

		s2, err := New("inst", path, time.Millisecond, 1024, 1<<20)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer s2.Close()
		if err := s2.Resume(cur); err != nil {
			t.Fatalf("文件增长后重启不应 ErrReset，实际 %v", err)
		}
		data, _, err := s2.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !strings.HasPrefix(string(data), strings.Repeat("x", 100)) {
			t.Fatalf("没有从正确位置续读：%q", data)
		}
	}
}

// TestRuntimeTruncateRegrowIsDetected 是计划第 5 条的验收用例：
// 同 inode 截断后立即涨回，且涨回后长度超过旧 offset。
func TestRuntimeTruncateRegrowIsDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, strings.Repeat("a", 80)+"\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	// 同一个 inode 被 O_TRUNC 后写入更长、头部完全不同的内容。
	writeFile(t, path, strings.Repeat("b", 200)+"\n")

	data, _, err := s.Next(context.Background())
	if len(data) != 0 {
		t.Fatalf("截断后不应再产出旧 offset 处的数据，实际 %q", data)
	}
	if !errors.Is(err, source.ErrReset) {
		t.Fatalf("截断后应立即返回 ErrReset，实际 %v", err)
	}
}

// TestRuntimeTruncateRegrowShortFile 覆盖旧 plan 没写、但同样会漏的短文件场景。
func TestRuntimeTruncateRegrowShortFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "aaa\nbbb\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	writeFile(t, path, "XXXXXXXXXX\n") // 11 > 旧 offset 8
	if data, _, err := s.Next(context.Background()); len(data) != 0 || !errors.Is(err, source.ErrReset) {
		t.Fatalf("短文件就地改写也应 ErrReset，得到 data=%q err=%v", data, err)
	}
}

// TestRenameDrainsOldFD 验证 rename 后不会立刻丢弃旧 fd：
// 旧文件里还没读的数据、以及轮转后继续写入的数据，都要先读出来。
func TestRenameDrainsOldFD(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "old1\nold2\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	// 写入方持有旧 fd。
	oldF, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open old fd: %v", err)
	}
	defer oldF.Close()

	oldPath := path + ".1"
	if err := os.Rename(path, oldPath); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "new1\n")

	// 旧 fd 里还有未读内容；路径已经换成新文件。
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "old1\nold2\n" {
		t.Fatalf("应先排空旧 fd，得到 data=%q err=%v", data, err)
	}

	// 轮转检测已经发生，写入方继续往旧 fd 追加。
	if _, err := oldF.WriteString("old3\n"); err != nil {
		t.Fatalf("append old fd: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "old3\n" {
		t.Fatalf("旧 fd 后续写入不能丢，得到 data=%q err=%v", data, err)
	}

	// 连续 drainPolls 次没有新字节后，才允许切换。
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	for {
		_, _, err = s.Next(ctx)
		if errors.Is(err, source.ErrReset) {
			break
		}
		if err != nil {
			t.Fatalf("等待轮转时出错：%v", err)
		}
	}

	// 模拟 pipeline 的 Reset + Resume：新文件从 0 开始。
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume new file: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "new1\n" {
		t.Fatalf("切换后应从新文件 0 开始，得到 data=%q err=%v", data, err)
	}
}

// TestPathDisappearsThenReappears 验证 rm 之后不退出、不丢弃旧 fd 的后续写入，
// 路径重现后重新判身份。
func TestPathDisappearsThenReappears(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	oldF, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open old fd: %v", err)
	}
	defer oldF.Close()

	// rm：路径消失，但写入方仍持有旧 fd。
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := oldF.WriteString("b\n"); err != nil {
		t.Fatalf("append old fd: %v", err)
	}

	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "b\n" {
		t.Fatalf("rm 后旧 fd 的写入不能丢，得到 data=%q err=%v", data, err)
	}

	// 路径持续不存在：必须等待，而不是返回 ErrSourceGone 退出。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("路径消失后应等待，实际 %v", err)
	}

	// 路径重现：重新判身份，走轮转。
	writeFile(t, path, "c\n")
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel2()
	for {
		_, _, err = s.Next(ctx2)
		if errors.Is(err, source.ErrReset) {
			break
		}
		if err != nil {
			t.Fatalf("等待路径重现时出错：%v", err)
		}
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume new file: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "c\n" {
		t.Fatalf("路径重现后应从新文件读，得到 data=%q err=%v", data, err)
	}
}

func TestLagBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "hello\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 6 {
		t.Fatalf("LagBytes = %d/%v，期望 6/true", lag, ok)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 0 {
		t.Fatalf("读完后 LagBytes = %d/%v，期望 0/true", lag, ok)
	}
}

// TestRenameDrainsWritesDuringGrace 验证排空窗口真的在“等”：
// 检测到换文件后，写入方在窗口内继续写旧 fd，数据仍要被读到。
func TestRenameDrainsWritesDuringGrace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "old1\n")

	s, err := New("inst", path, 20*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	oldF, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open old fd: %v", err)
	}
	defer oldF.Close()
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "new1\n")

	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		data, _, err := s.Next(context.Background())
		ch <- result{data, err}
	}()

	// 给 Next 至少一次空轮询，然后在排空窗口内写旧 fd。
	time.Sleep(25 * time.Millisecond)
	if _, err := oldF.WriteString("old2\n"); err != nil {
		t.Fatalf("append old fd: %v", err)
	}

	select {
	case got := <-ch:
		if got.err != nil || string(got.data) != "old2\n" {
			t.Fatalf("排空窗口内写入的数据丢失：data=%q err=%v", got.data, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待 Next 超时")
	}
}
