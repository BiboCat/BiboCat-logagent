package logfile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logagent/internal/source"
)

func TestNextLinesReturnsCompletePhysicalLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\nb\r\n\nc\r\npart")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	lines, err := s.NextLines(context.Background())
	if err != nil {
		t.Fatalf("NextLines: %v", err)
	}
	if len(lines) != 4 {
		t.Fatalf("lines = %d，期望 4", len(lines))
	}
	wantData := []string{"a\n", "b\r\n", "\n", "c\r\n"}
	wantWidth := []int{2, 3, 1, 3}
	wantOffset := []uint64{0, 2, 5, 6}
	var lastEnd int64
	for i, line := range lines {
		if string(line.Data) != wantData[i] {
			t.Fatalf("line[%d].Data = %q，期望 %q", i, line.Data, wantData[i])
		}
		if line.Width != wantWidth[i] {
			t.Fatalf("line[%d].Width = %d，期望 %d", i, line.Width, wantWidth[i])
		}
		if line.Offset != wantOffset[i] {
			t.Fatalf("line[%d].Offset = %d，期望 %d", i, line.Offset, wantOffset[i])
		}
		if line.EndKey == "" {
			t.Fatalf("line[%d].EndKey 为空", i)
		}
		cs := resumeCursor(t, line.End)
		if cs.Offset <= lastEnd {
			t.Fatalf("line[%d].End.Offset = %d，应大于 previous %d", i, cs.Offset, lastEnd)
		}
		lastEnd = cs.Offset
	}

	// 半行不返回，也不推进位置；补上换行后才返回。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	got, err := s.NextLines(ctx)
	if len(got) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("半行应等待到超时，得到 lines=%d err=%v", len(got), err)
	}
	appendFile(t, path, "ial\n")
	lines, err = s.NextLines(context.Background())
	if err != nil {
		t.Fatalf("NextLines after append: %v", err)
	}
	if len(lines) != 1 || string(lines[0].Data) != "partial\n" || lines[0].Offset != 9 {
		t.Fatalf("补齐后的半行错误：%+v", lines)
	}
}

func TestNextLinesContextCancelDoesNotConsume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "x\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if lines, err := s.NextLines(ctx); len(lines) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消 context 不应返回行，得到 lines=%d err=%v", len(lines), err)
	}
	lines, err := s.NextLines(context.Background())
	if err != nil || len(lines) != 1 || string(lines[0].Data) != "x\n" {
		t.Fatalf("取消后应从原位置重试，得到 lines=%+v err=%v", lines, err)
	}
}

func TestNextLinesPostReadTruncateDiscardsBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "aaa\nbbb\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	fired := false
	s.testAfterRead = func() {
		if fired {
			return
		}
		fired = true
		if err := os.WriteFile(path, []byte("zz\n"), 0o600); err != nil {
			t.Errorf("WriteFile: %v", err)
		}
	}

	lines, err := s.NextLines(context.Background())
	if len(lines) != 0 {
		t.Fatalf("读后发生截断不应返回行，得到 %+v", lines)
	}
	if !errors.Is(err, source.ErrReset) {
		t.Fatalf("读后截断应 ErrReset，实际 %v", err)
	}
}

func TestNextLinesOldLinesBeforeReset(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\na2\n")

	// 窗口只有 4 字节，先只读到 a1\n，保留 a2\n 给轮转后读取。
	s, err := New("inst", path, 5*time.Millisecond, 4, 1<<20,
		WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	lines, err := s.NextLines(context.Background())
	if err != nil || len(lines) != 1 || string(lines[0].Data) != "a1\n" {
		t.Fatalf("first lines=%+v err=%v", lines, err)
	}

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "b1\n")

	// 旧 fd 仍有 a2\n，必须先交付旧 epoch 行。
	lines, err = s.NextLines(context.Background())
	if err != nil || len(lines) != 1 || string(lines[0].Data) != "a2\n" {
		t.Fatalf("旧 fd 剩余行应为 a2，得到 lines=%+v err=%v", lines, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	lines, err = s.NextLines(ctx)
	if len(lines) != 0 || !errors.Is(err, source.ErrReset) {
		t.Fatalf("排空后应返回 ErrReset 且不带行，得到 lines=%+v err=%v", lines, err)
	}
}

func TestPositionKeyStableAcrossHeadGrowth(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a\n")

	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	lines, err := s1.NextLines(context.Background())
	if err != nil || len(lines) != 1 {
		t.Fatalf("first lines=%+v err=%v", lines, err)
	}
	key := lines[0].EndKey
	firstCursor := resumeCursor(t, lines[0].End)
	_ = s1.Close()

	appendFile(t, path, strings.Repeat("b", 200)+"\n")

	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New2: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close() })
	if err := s2.Resume(""); err != nil {
		t.Fatalf("Resume2: %v", err)
	}
	lines, err = s2.NextLines(context.Background())
	if err != nil || len(lines) == 0 {
		t.Fatalf("second lines=%+v err=%v", lines, err)
	}
	if lines[0].EndKey != key {
		t.Fatalf("head 增长后稳定键改变：got %q want %q", lines[0].EndKey, key)
	}
	secondCursor := resumeCursor(t, lines[0].End)
	if secondCursor.HeadLen != 64 || firstCursor.HeadLen != 2 {
		t.Fatalf("head 长度应随文件增长扩展：first=%d second=%d",
			firstCursor.HeadLen, secondCursor.HeadLen)
	}
	if firstCursor.Offset != secondCursor.Offset {
		t.Fatalf("同一行尾 offset 不应改变：%d != %d", firstCursor.Offset, secondCursor.Offset)
	}
}

func TestNextLinesCancelAfterReadDoesNotConsume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.testAfterRead = cancel
	lines, err := s.NextLines(ctx)
	if len(lines) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("读后取消不应返回行，得到 %+v err=%v", lines, err)
	}
	s.testAfterRead = nil
	lines, err = s.NextLines(context.Background())
	if err != nil || len(lines) != 1 || string(lines[0].Data) != "a\n" || lines[0].Offset != 0 {
		t.Fatalf("取消后应从原位置重试，得到 %+v err=%v", lines, err)
	}
}
