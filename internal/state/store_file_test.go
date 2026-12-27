//go:build linux

package state

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"logagent/internal/record"
)

func now() time.Time { return time.Now().UTC() }

// TestFileStoreRoundTrip 验证基本写入与读回。
func TestFileStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}

	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	stream := record.StreamID("file://a@/x.log")
	if err := s.Append(Position{Stream: stream, Epoch: 2, Cursor: "cur1", Offset: 42, Updated: now()}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2, err := OpenFileStore(dir)
	if err != nil {
		t.Fatalf("OpenFileStore（重开）: %v", err)
	}
	got, err := s2.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p, ok := got[stream]
	if !ok {
		t.Fatal("应能读回该流")
	}
	if p.Epoch != 2 || p.Cursor != "cur1" || p.Offset != 42 {
		t.Fatalf("读回的进度不符：%+v", p)
	}
}

// TestFileStoreLastWriteWins 验证同一流多次写入时后写的生效。
func TestFileStoreLastWriteWins(t *testing.T) {
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	s := mustOpenStore(t, dir)
	stream := record.StreamID("s")

	if err := s.Append(Position{Stream: stream, Epoch: 0, Cursor: "c1", Offset: 10, Updated: now()}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(Position{Stream: stream, Epoch: 0, Cursor: "c2", Offset: 20, Updated: now()}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s2 := mustOpenStore(t, dir)
	got, err := s2.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got[stream].Cursor != "c2" {
		t.Fatalf("应以后写入为准，实际 %q", got[stream].Cursor)
	}
}

// TestFileStoreTornTailIsDiscarded 锁定不变量 I6 的磁盘侧实现：
// 撕裂的尾部必须被丢弃，并用更早的进度恢复——宁可重复，不可丢失。
func TestFileStoreTornTailIsDiscarded(t *testing.T) {
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	s := mustOpenStore(t, dir)
	good := record.StreamID("good")
	if err := s.Append(Position{Stream: good, Epoch: 0, Cursor: "c-good", Offset: 10, Updated: now()}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	path := filepath.Join(dir, "state.log")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	// 追加一行写了一半的记录（模拟断电）
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.WriteString(`{"v":1,"stream":"torn","epoch":0,"cur`); err != nil {
		t.Fatalf("WriteString: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2 := mustOpenStore(t, dir)
	got, err := s2.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if _, ok := got[good]; !ok {
		t.Fatal("完整的记录必须被保留")
	}
	if _, ok := got["torn"]; ok {
		t.Fatal("撕裂的记录绝不能被信任")
	}

	// 脏尾部应被截断，避免下次启动重复扫描、也避免新 append 接在垃圾后面
	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat（截断后）: %v", err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("脏尾部未被截断：before=%d after=%d", before.Size(), after.Size())
	}
}

// TestFileStoreRejectsBadCRC 验证校验和不匹配的行被拒绝。
func TestFileStoreRejectsBadCRC(t *testing.T) {
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	s := mustOpenStore(t, dir)
	stream := record.StreamID("s")
	if err := s.Append(Position{Stream: stream, Epoch: 0, Cursor: "c1", Offset: 10, Updated: now()}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	path := filepath.Join(dir, "state.log")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	// 把 offset 的 10 改成 99，但不更新 CRC —— 模拟位翻转
	if len(b) < 20 {
		t.Fatalf("状态文件太短，无法测试：%q", b)
	}
	tampered := make([]byte, len(b))
	copy(tampered, b)
	for i := 0; i < len(tampered)-1; i++ {
		if tampered[i] == '1' && tampered[i+1] == '0' {
			tampered[i] = '9'
			tampered[i+1] = '9'
			break
		}
	}
	if err := os.WriteFile(path, tampered, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	s2 := mustOpenStore(t, dir)
	got, err := s2.Load()
	if err == nil {
		t.Fatal("完整坏行必须报错")
	}
	b, err = os.ReadFile(path)
	if err != nil || string(b) != string(tampered) {
		t.Fatal("原件被修改")
	}
	if _, ok := got[stream]; ok {
		t.Fatal("校验和不匹配的记录绝不能被信任")
	}
}

// TestFileStoreMissingFile 验证首次启动（没有状态文件）不是错误。
func TestFileStoreMissingFile(t *testing.T) {
	dir := t.TempDir()
	if e := os.Chmod(dir, 0700); e != nil {
		t.Fatal(e)
	}
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	got, err := s.Load()
	if err != nil {
		t.Fatalf("空目录 Load 不应报错：%v", err)
	}
	if len(got) != 0 {
		t.Fatalf("空目录应返回空进度，实际 %d 条", len(got))
	}
}
func mustOpenStore(t *testing.T, dir string) *FileStore {
	t.Helper()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
