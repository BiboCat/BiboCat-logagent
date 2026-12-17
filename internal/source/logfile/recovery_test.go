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

type failingHandoffStore struct {
	loadErr error
	saveErr error
	entries []handoffEntry
}

func (f *failingHandoffStore) Load() ([]handoffEntry, error) {
	return append([]handoffEntry(nil), f.entries...), f.loadErr
}

func (f *failingHandoffStore) Save(entries []handoffEntry) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	f.entries = append([]handoffEntry(nil), entries...)
	return nil
}

func TestResumeRecordsCurrentFileInJournal(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, time.Millisecond, 1024, 1<<20, WithStateDir(stateDir))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if len(s.journal.entries) != 1 {
		t.Fatalf("journal entries = %d, want current file recorded", len(s.journal.entries))
	}
	e := s.journal.entries[0]
	if e.Path != path || e.IDOK != s.idOK || e.Dev != s.dev || e.Ino != s.ino {
		t.Fatalf("journal entry = %+v, current = %d/%d", e, s.dev, s.ino)
	}
	if e.Head != s.head || e.HeadLen != s.headLen {
		t.Fatalf("journal head = %q/%d, current = %q/%d", e.Head, e.HeadLen, s.head, s.headLen)
	}
}

func TestEmptyCursorReplaysEarliestJournalEntry(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if data, _, err := s1.Next(context.Background()); err != nil || string(data) != "a1\n" {
		t.Fatalf("read A: data=%q err=%v", data, err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	s1.mu.Lock()
	err = s1.checkLocked()
	s1.mu.Unlock()
	if err != nil {
		t.Fatalf("pin B: %v", err)
	}
	_ = s1.Close()

	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(""); err != nil {
		t.Fatalf("Resume empty cursor with journal: %v", err)
	}
	data, _, err := s2.Next(context.Background())
	if err != nil || string(data) != "a1\n" {
		t.Fatalf("empty cursor must replay earliest entry A, got data=%q err=%v", data, err)
	}
}

func TestHandoffRecoveryCurrentMissingPendingSurvives(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	_, cA, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	s1.mu.Lock()
	err = s1.checkLocked()
	s1.mu.Unlock()
	if err != nil {
		t.Fatalf("pin B: %v", err)
	}
	_ = s1.Close()

	// 当前文件 A 在重启前被外部删除，但 B 仍在日志里。
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove A: %v", err)
	}
	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cA); !errors.Is(err, source.ErrReset) {
		t.Fatalf("Resume with current gone but pending B err = %v, want ErrReset", err)
	}
	if s2.f != nil {
		t.Fatal("当前文件已丢失时不能按当前 path 打开 C/B 冒充当前文件")
	}
	cur, err := s2.StartEpoch(context.Background())
	if err != nil {
		t.Fatalf("StartEpoch: %v", err)
	}
	if cur == "" {
		t.Fatal("StartEpoch 返回空 cursor")
	}
	data, _, err := s2.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("应继续读 pending B，得到 data=%q err=%v", data, err)
	}
}

func TestPendingMissingFailsClosed(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	_, cA, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	s1.mu.Lock()
	err = s1.checkLocked()
	s1.mu.Unlock()
	if err != nil {
		t.Fatalf("pin B: %v", err)
	}
	_ = s1.Close()

	// pending B 已经不存在，路径上出现 C。绝不能跳过 B 去读 C。
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove B: %v", err)
	}
	writeFile(t, path, "c1\n")
	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cA); err != nil {
		t.Fatalf("Resume current A: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _, err = s2.Next(ctx)
	if !errors.Is(err, source.ErrHandoffLost) {
		t.Fatalf("pending 丢失应 ErrHandoffLost，实际 %v", err)
	}
}

func TestRenamedPendingFoundByScanAndOrderPreserved(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	newSource := func() *Source {
		t.Helper()
		s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
			WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return s
	}
	s1 := newSource()
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	_, cA, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	s1.mu.Lock()
	err = s1.checkLocked()
	s1.mu.Unlock()
	if err != nil {
		t.Fatalf("pin B: %v", err)
	}
	_ = s1.Close()

	// B 被改名成 B.1，路径上出现 C。重启后 state cursor 仍指 A。
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")

	s2 := newSource()
	defer s2.Close()
	if err := s2.Resume(cA); err != nil {
		t.Fatalf("Resume s2: %v", err)
	}

	// A 排空后先切 B（通过身份在 B.1 找到），再切 C。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s2.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待 A 排空应 ErrReset，实际 %v", err)
	}
	if _, err := s2.StartEpoch(context.Background()); err != nil {
		t.Fatalf("StartEpoch B: %v", err)
	}
	data, _, err := s2.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("应读 B，得到 data=%q err=%v", data, err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if _, _, err := s2.Next(ctx2); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待 B 排空应 ErrReset，实际 %v", err)
	}
	if _, err := s2.StartEpoch(context.Background()); err != nil {
		t.Fatalf("StartEpoch C: %v", err)
	}
	data, _, err = s2.Next(context.Background())
	if err != nil || string(data) != "c1\n" {
		t.Fatalf("应读 C，得到 data=%q err=%v", data, err)
	}
}

func TestJournalWriteFailureDoesNotPin(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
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
	s.journal.store = &failingHandoffStore{saveErr: errors.New("disk full")}

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "b1\n")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _, err = s.Next(ctx)
	if err == nil || !strings.Contains(err.Error(), "persist handoff") {
		t.Fatalf("交接日志写入失败应返回错误，实际 %v", err)
	}
	s.mu.Lock()
	pending := len(s.pending)
	s.mu.Unlock()
	if pending != 0 {
		t.Fatalf("日志写入失败后不能 pin 新文件，pending=%d", pending)
	}
}

func TestStartEpochCursorNonEmpty(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	writeFile(t, path, "b1\n")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := s.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待排空应 ErrReset，实际 %v", err)
	}
	cur, err := s.StartEpoch(context.Background())
	if err != nil {
		t.Fatalf("StartEpoch: %v", err)
	}
	if cur == "" {
		t.Fatal("StartEpoch 返回空 cursor")
	}
	cs := resumeCursor(t, cur)
	if cs.Offset != 0 || cs.Dev == 0 || cs.Ino == 0 || cs.Head == "" {
		t.Fatalf("新 epoch cursor 不完整：%+v", cs)
	}
}

func TestResumeCurrentMissingNoPendingResetsToNewPath(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	_, cA, err := s1.Next(context.Background())
	if err != nil {
		t.Fatalf("Next A: %v", err)
	}
	_ = s1.Close()

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove A: %v", err)
	}
	writeFile(t, path, "n1\n")

	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cA); !errors.Is(err, source.ErrReset) {
		t.Fatalf("当前文件丢失且无 pending 时应走 ErrReset，实际 %v", err)
	}
	cur, err := s2.StartEpoch(context.Background())
	if err != nil || cur == "" {
		t.Fatalf("StartEpoch: cursor=%q err=%v", cur, err)
	}
	data, _, err := s2.Next(context.Background())
	if err != nil || string(data) != "n1\n" {
		t.Fatalf("应从新 path 读取 n1，data=%q err=%v", data, err)
	}
}

func TestUpgradeFromV013CursorWithoutJournal(t *testing.T) {
	stateDir := t.TempDir()
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\nb1\n")

	s1, err := New("inst", path, 5*time.Millisecond, 3, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	// 只读第一行，模拟 v0.1.3 的 state.log 里只有这个 cursor。
	data, c1, err := s1.Next(context.Background())
	if err != nil || string(data) != "a1\n" {
		t.Fatalf("read A: data=%q err=%v", data, err)
	}
	_ = s1.Close()

	// v0.1.3 没有交接日志：删掉它，启动不能被“日志损坏/缺失”阻塞。
	if err := os.RemoveAll(filepath.Join(stateDir, "handoff")); err != nil {
		t.Fatalf("remove handoff: %v", err)
	}
	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(c1); err != nil {
		t.Fatalf("Resume v0.1.3 cursor without journal: %v", err)
	}
	data, _, err = s2.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("升级后应从 cursor 续读 b1，data=%q err=%v", data, err)
	}
}
