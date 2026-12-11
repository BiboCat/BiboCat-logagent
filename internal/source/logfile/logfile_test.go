package logfile

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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
