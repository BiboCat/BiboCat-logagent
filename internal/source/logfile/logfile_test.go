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

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("等待条件超时")
}

// TestMultiRotationPinsMiddleFile 是 plan 第 4 条的验收用例：
// 在 drain 窗口内连续 rename A→B→C，A/B/C 三个文件的完整记录都要送达，
// 中间的 B 绝不能被跳过。
func TestMultiRotationPinsMiddleFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\na2\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithDrainWindow(100*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "a1\na2\n" {
		t.Fatalf("读 A 失败：data=%q err=%v", data, err)
	}

	// A→B：B 出现在 path 上。
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		d, _, e := s.Next(ctx)
		ch <- result{d, e}
	}()

	// 等 B 被 pin 住，再在 A 还处于 drain 窗口时把 B 转成 C。
	waitFor(t, func() bool {
		r, _ := s.Counters()
		return r >= 1
	})
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")

	var got result
	select {
	case got = <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("等待 A 排空超时")
	}
	if !errors.Is(got.err, source.ErrReset) {
		t.Fatalf("A 排空后应返回 ErrReset，实际 data=%q err=%v", got.data, got.err)
	}

	// Resume("") 必须采用 pinned 的 B，而不是按当前 path 重开 C。
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume B: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("B 被跳过了：data=%q err=%v", data, err)
	}

	// B 排空后切到 C。
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if _, _, err := s.Next(ctx2); !errors.Is(err, source.ErrReset) {
		t.Fatalf("B 排空后应返回 ErrReset，实际 %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume C: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "c1\n" {
		t.Fatalf("读 C 失败：data=%q err=%v", data, err)
	}
}

// TestRenameDuringCheckStillDrainsOldFile 是 plan 第 5 条的验收用例：
// 检查打开 fd 之后、身份比较之前 path 被 rename，检查仍然基于同一个
// fd，不会把 rename 误判成就地改写；旧文件未读数据不丢。
func TestRenameDuringCheckStillDrainsOldFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	fired := false
	var hookErr error
	s.testAfterSnapshot = func() {
		if fired {
			return
		}
		fired = true
		if err := os.Rename(path, path+".1"); err != nil {
			hookErr = err
			return
		}
		if err := os.WriteFile(path, []byte("new\n"), 0o600); err != nil {
			hookErr = err
		}
	}

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	data, _, err := s.Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(data) != "old\n" {
		t.Fatalf("应继续读旧 fd，得到 %q", data)
	}
	if hookErr != nil {
		t.Fatalf("替身操作失败：%v", hookErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("旧 fd 排空后应 ErrReset，实际 %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume new file: %v", err)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "new\n" {
		t.Fatalf("切到新文件后读取失败：data=%q err=%v", data, err)
	}
}

// TestReadConsistencyDiscardsBatchOnTruncate 是 plan 第 6 条的验收用例：
// 读取结束、交给 sink 之前发生 copytruncate，坏批次必须在 ack 前丢弃，
// 并且不能产出跨代或错误 offset 的记录。
func TestReadConsistencyDiscardsBatchOnTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "aaa\nbbb\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	fired := false
	var hookErr error
	s.testAfterRead = func() {
		if fired {
			return
		}
		fired = true
		if err := os.WriteFile(path, []byte("zz\n"), 0o600); err != nil {
			hookErr = err
		}
	}

	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	data, _, err := s.Next(context.Background())
	if len(data) != 0 {
		t.Fatalf("读后发生截断时不应返回数据，实际 %q", data)
	}
	if !errors.Is(err, source.ErrReset) {
		t.Fatalf("读后发生截断应返回 ErrReset，实际 %v", err)
	}
	if hookErr != nil {
		t.Fatalf("替身操作失败：%v", hookErr)
	}
}

// TestRefreshHeadRefusesNewPrefixWithoutVerification 锁定 plan 第 7 条：
// refreshHead 不能在没有验证旧前缀的情况下采纳新 head，否则会把
// “新 head + 旧 offset”写进 cursor。
func TestRefreshHeadRefusesNewPrefixWithoutVerification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "abc\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	s.mu.Lock()
	oldHead, oldLen := s.head, s.headLen
	// 原地改写前缀并让文件增长，制造“refresh 会看到新前缀”的条件。
	if err := os.WriteFile(path, []byte("ZZZ\nmore\n"), 0o600); err != nil {
		s.mu.Unlock()
		t.Fatalf("WriteFile: %v", err)
	}
	err = s.refreshHeadLocked(true)
	s.mu.Unlock()

	if !errors.Is(err, source.ErrReset) {
		t.Fatalf("旧前缀不匹配时应返回 ErrReset，实际 %v", err)
	}
	if s.head != oldHead || s.headLen != oldLen {
		t.Fatalf("旧前缀不匹配时不应修改 head：now %q/%d, want %q/%d",
			s.head, s.headLen, oldHead, oldLen)
	}
}

// TestResumeRejectsInconsistentCursor 锁定 plan 第 10 条：损坏/自相矛盾的
// cursor 必须 ErrReset，不能跳过身份校验。
func TestResumeRejectsInconsistentCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "hello\n")

	cases := []struct {
		name string
		pos  cursorState
	}{
		{"negative head len", cursorState{HeadLen: -1, Head: "x"}},
		{"head len too large", cursorState{HeadLen: 65, Head: strings.Repeat("a", 16)}},
		{"offset without head", cursorState{Offset: 3}},
		{"head len without head", cursorState{HeadLen: 3}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer s.Close()

			b, err := json.Marshal(c.pos)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			err = s.Resume(source.Cursor(b))
			if !errors.Is(err, source.ErrReset) {
				t.Fatalf("期望 ErrReset，实际 %v", err)
			}
		})
	}
}

// TestLagBytesAndCountersFollowCurrentPath 锁定 plan 第 9 条：
// rename 后 lag 反映当前 path 的新文件，path gone 后不再拿旧 fd 的
// size 冒充，并且有 source_rotations/source_gone 计数。
func TestLagBytesAndCountersFollowCurrentPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 0 {
		t.Fatalf("读完后 lag = %d/%v，期望 0/true", lag, ok)
	}

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "new!\n") // 5 字节

	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 5 {
		t.Fatalf("轮转后 lag = %d/%v，期望 5/true（新文件）", lag, ok)
	}
	if r, _ := s.Counters(); r != 1 {
		t.Fatalf("source_rotations = %d，期望 1", r)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked after remove: %v", err)
	}
	if lag, ok := s.LagBytes(); ok {
		t.Fatalf("path gone 后 lag 应为 unknown，实际 %d/true", lag)
	}
	if _, g := s.Counters(); g != 1 {
		t.Fatalf("source_gone = %d，期望 1", g)
	}
}

// TestDrainWindowOption 验证配置化的 drain 窗口按轮询次数换算。
func TestDrainWindowOption(t *testing.T) {
	s, err := New("inst", "x.log", 100*time.Millisecond, 1024, 1024,
		WithDrainWindow(500*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s.drainPolls != 5 {
		t.Fatalf("drainPolls = %d，期望 5", s.drainPolls)
	}
	s2, err := New("inst", "x.log", time.Millisecond, 1024, 1024)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s2.drainPolls != defaultDrainPolls {
		t.Fatalf("默认 drainPolls = %d，期望 %d", s2.drainPolls, defaultDrainPolls)
	}
}

// TestWritesAfterDrainWindowAreOutsideGuarantee 记录 plan 第 8 条明确
// 承认的已知边界：窗口到期切换并关闭旧 fd 之后，旧文件再被写入的数据
// 不会被本版本采集。窗口到期时 Source 会打 warning（不在本测试断言）。
func TestWritesAfterDrainWindowAreOutsideGuarantee(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20,
		WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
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
	writeFile(t, path, "b\n")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待切换应 ErrReset，实际 %v", err)
	}

	// 窗口外写入旧 fd：本版本已经不持有旧 fd，应读不到。
	if _, err := oldF.WriteString("late\n"); err != nil {
		t.Fatalf("write old fd: %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume new file: %v", err)
	}
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "b\n" {
		t.Fatalf("新文件读取失败：data=%q err=%v", data, err)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	data, _, err = s.Next(ctx2)
	if len(data) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("窗口外旧文件写入不应被采集：data=%q err=%v", data, err)
	}
}

// TestDataReadResetsDrainIdlePolls 锁定混沌测试真实踩到的回归：
// 旧 fd 在轮转后先空了若干次轮询，随后又有新字节；读新字节必须把
// 空轮询计数清零，否则下一次短暂 EOF 就会立刻切换、提前关掉旧 fd。
func TestDataReadResetsDrainIdlePolls(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithDrainWindow(100*time.Millisecond)) // drainPolls = 20
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	oldF, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open old fd: %v", err)
	}
	defer oldF.Close()

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "b\n")

	// 让旧 fd 空转一段时间，积累 idlePolls，但不要撑满 20 次。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("空转期间应等待到超时，实际 %v", err)
	}

	s.mu.Lock()
	before := s.idlePolls
	s.mu.Unlock()
	if before == 0 {
		t.Fatal("测试前提不成立：idlePolls 应已累积")
	}

	if _, err := oldF.WriteString("late\n"); err != nil {
		t.Fatalf("write old fd: %v", err)
	}
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "late\n" {
		t.Fatalf("旧 fd 的新字节应被读到：data=%q err=%v", data, err)
	}

	s.mu.Lock()
	after := s.idlePolls
	s.mu.Unlock()
	if after != 0 {
		t.Fatalf("读到新字节后 idlePolls 应清零，实际 %d（之前 %d）", after, before)
	}
}

// TestRefreshHeadDoesNotClearOnShrink 锁定 plan 第 10 条：
// refreshHead 在文件变短时也不能把已经建立的 head 清空。
func TestRefreshHeadDoesNotClearOnShrink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "abcd\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	s.mu.Lock()
	oldHead, oldLen := s.head, s.headLen
	if err := os.Truncate(path, 0); err != nil {
		s.mu.Unlock()
		t.Fatalf("Truncate: %v", err)
	}
	err = s.refreshHeadLocked(true)
	s.mu.Unlock()

	if err != nil {
		t.Fatalf("文件变短时 refreshHead 应保持旧 head 而不是报错：%v", err)
	}
	if s.head != oldHead || s.headLen != oldLen {
		t.Fatalf("文件变短时 refreshHead 不应清空 head：now %q/%d, want %q/%d",
			s.head, s.headLen, oldHead, oldLen)
	}
}

// TestCursorRefusesChangedHead 锁定 plan 第 7 条：cursor() 调 refreshHead
// 时如果旧前缀不匹配，必须返回 ErrReset，禁止写入“新 head + 旧 offset”。
func TestCursorRefusesChangedHead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "abc\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	s.mu.Lock()
	s.off = 2
	oldHead, oldLen := s.head, s.headLen
	if err := os.WriteFile(path, []byte("ZZZ\nmore\n"), 0o600); err != nil {
		s.mu.Unlock()
		t.Fatalf("WriteFile: %v", err)
	}
	_, err = s.cursorLocked()
	s.mu.Unlock()

	if !errors.Is(err, source.ErrReset) {
		t.Fatalf("旧前缀不匹配时 cursor 应返回 ErrReset，实际 %v", err)
	}
	if s.head != oldHead || s.headLen != oldLen {
		t.Fatalf("cursor 失败时不应改动 head：now %q/%d, want %q/%d",
			s.head, s.headLen, oldHead, oldLen)
	}
}

// TestReopenFailureKeepsPendingQueue 锁定一个容易踩的边界：
// needsReopen 时 path 暂时不存在，Resume("") 返回 ErrSourceGone 给
// resumeWithWait 重试；此时不能把已经 pin 住的轮转文件队列丢掉。
func TestReopenFailureKeepsPendingQueue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	// A→B：把 B pin 住，但先不切换。
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "b\n")
	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked: %v", err)
	}

	// 把 A 从归档名挪回 path：现在 path 与当前 fd 又是同一个 inode，
	// 而 B 已留在 pending 队列里。
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove B: %v", err)
	}
	if err := os.Rename(path+".1", path); err != nil {
		t.Fatalf("rename A back: %v", err)
	}

	// 就地改写 A，触发 needsReopen。
	if err := os.WriteFile(path, []byte("zz\n"), 0o600); err != nil {
		t.Fatalf("rewrite A: %v", err)
	}
	if _, _, err := s.Next(context.Background()); !errors.Is(err, source.ErrReset) {
		t.Fatalf("就地改写应 ErrReset，实际 %v", err)
	}

	// 重开时 path 不存在：Resume("") 应失败，但 pending 不能被清空。
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove A: %v", err)
	}
	if err := s.Resume(""); !errors.Is(err, source.ErrSourceGone) {
		t.Fatalf("path 不存在时 Resume(\"\") 应返回 ErrSourceGone，实际 %v", err)
	}
	s.mu.Lock()
	pendingAfterFailure := len(s.pending)
	s.mu.Unlock()
	if pendingAfterFailure != 1 {
		t.Fatalf("重开失败后 pending 队列被清空：len=%d", pendingAfterFailure)
	}

	// path 重现后重试仍成功，pending 保留。
	writeFile(t, path, "zz\n")
	if err := s.Resume(""); err != nil {
		t.Fatalf("path 重现后 Resume: %v", err)
	}
	s.mu.Lock()
	pendingAfterRetry := len(s.pending)
	s.mu.Unlock()
	if pendingAfterRetry != 1 {
		t.Fatalf("重试成功后 pending 队列丢失：len=%d", pendingAfterRetry)
	}
}

// TestLagIncludesCurrentAndAllPinnedFiles 锁定 v0.1.3 lag 计算范围：
// 当前 fd 的剩余字节 + 所有已 pin 的轮转文件；A 已读空、B 尚未读时
// lag 不能丢掉 B。
func TestLagIncludesCurrentAndAllPinnedFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithDrainWindow(30*time.Millisecond)) // 6 次轮询
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if data, _, err := s.Next(context.Background()); err != nil || string(data) != "a1\n" {
		t.Fatalf("读 A 第一条失败：data=%q err=%v", data, err)
	}

	// A 里再生成一条未读数据，然后轮转到 B。
	oldF, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open A: %v", err)
	}
	if _, err := oldF.WriteString("a2\n"); err != nil {
		t.Fatalf("append A: %v", err)
	}
	_ = oldF.Close()
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")

	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked pin B: %v", err)
	}
	// A 剩余 3 + B 3。
	if lag, ok := s.LagBytes(); !ok || lag != 6 {
		t.Fatalf("A→B 后 lag = %d/%v，期望 6/true（A 剩余 3 + B 3）", lag, ok)
	}

	// 还没读 A 剩余内容时再发生 B→C，两个 pinned 文件都要计入。
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\nc2\n") // 6 字节
	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked pin C: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 12 {
		t.Fatalf("A→B→C 后 lag = %d/%v，期望 12/true（A 3 + B 3 + C 6）", lag, ok)
	}

	// 把 A 剩余的一条读走，B、C 仍未读。
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "a2\n" {
		t.Fatalf("读 A 剩余数据失败：data=%q err=%v", data, err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 9 {
		t.Fatalf("读完 A 后 lag = %d/%v，期望 9/true（B 3 + C 6）", lag, ok)
	}

	// A 排空后切换并 Resume 到 B，此时 B 尚未读；lag 必须仍包含 B+C。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待 A 排空应返回 ErrReset，实际 %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 9 {
		t.Fatalf("切换到 B 后 lag = %d/%v，期望 9/true（B 未读 + C 未读）", lag, ok)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume B: %v", err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 9 {
		t.Fatalf("Resume 到 B 后 lag = %d/%v，期望 9/true（B 未读 + C 未读）", lag, ok)
	}
	data, _, err = s.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("读 B 失败：data=%q err=%v", data, err)
	}
	if lag, ok := s.LagBytes(); !ok || lag != 6 {
		t.Fatalf("读完 B 后 lag = %d/%v，期望 6/true（只剩 C）", lag, ok)
	}
}

// TestSourceGoneNotDoubleCountedAcrossPinnedSwitch 锁定 plan 第 6 条：
// 路径消失后切换到 pinned 文件，路径仍然不存在时不能再次计入 source_gone。
func TestSourceGoneNotDoubleCountedAcrossPinnedSwitch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked pin B: %v", err)
	}

	// 路径消失；旧 A 还在排空，B 仍在 pending。
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove path: %v", err)
	}
	s.mu.Lock()
	err = s.checkLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("checkLocked gone: %v", err)
	}
	if _, g := s.Counters(); g != 1 {
		t.Fatalf("首次路径消失后 source_gone = %d，期望 1", g)
	}
	if _, ok := s.LagBytes(); ok {
		t.Fatal("路径消失后 lag 应为 unknown")
	}

	// A 排空后切到 B；路径仍然不存在。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待 A 排空应返回 ErrReset，实际 %v", err)
	}
	if _, ok := s.LagBytes(); ok {
		t.Fatal("切换到 pinned 文件但路径仍不存在时 lag 应为 unknown")
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume B: %v", err)
	}

	// 先把 pinned B 里已有的一条读出来，再等待；下一次 Next 会再次
	// 触发 checkLocked，同一次持续消失不能重复计数。
	data, _, err := s.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("路径消失后仍应能从 pinned B 读出数据：data=%q err=%v", data, err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if _, _, err := s.Next(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("路径仍不存在时应等待到超时，实际 %v", err)
	}
	if _, g := s.Counters(); g != 1 {
		t.Fatalf("切换 pinned 文件后 source_gone 重复计数：%d，期望 1", g)
	}
}
