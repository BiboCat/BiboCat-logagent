package logfile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"logagent/internal/source"
)

type fakeWatcher struct {
	events   chan wakeEvent
	overflow atomic.Bool
	mu       sync.Mutex
	watched  string
}

func newFakeWatcher() *fakeWatcher {
	return &fakeWatcher{events: make(chan wakeEvent, 1)}
}

func (w *fakeWatcher) Events() <-chan wakeEvent { return w.events }
func (w *fakeWatcher) WatchFile(path string) error {
	w.mu.Lock()
	w.watched = path
	w.mu.Unlock()
	return nil
}
func (w *fakeWatcher) TakeOverflow() bool { return w.overflow.Swap(false) }
func (w *fakeWatcher) Close()             {}
func (w *fakeWatcher) emitOverflow() {
	w.overflow.Store(true)
	select {
	case w.events <- wakeEvent{overflow: true}:
	default:
	}
}

func TestInotifyWakesFasterThanLongPoll(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify 只在 Linux 可用")
	}
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Second, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if s.watcherDisabled || s.watcher == nil {
		t.Skip("当前环境 inotify 不可用，跳过真实事件唤醒测试")
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next initial: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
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
	time.Sleep(50 * time.Millisecond)
	appendFile(t, path, "b1\n")
	select {
	case got := <-ch:
		if got.err != nil || string(got.data) != "b1\n" {
			t.Fatalf("inotify 唤醒后应读到 b1，data=%q err=%v", got.data, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inotify 没有在 2 秒内唤醒（轮询间隔是 5 秒）")
	}
}

func TestInotifyInitFailureFallsBackToPolling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 10*time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.newWatcher = func(root, file string) (fileWatcher, error) {
		return nil, errors.New("inotify unavailable")
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if !s.watcherDisabled || s.watcher != nil {
		t.Fatalf("初始化失败后应退化为轮询：disabled=%v watcher=%v",
			s.watcherDisabled, s.watcher)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next initial: %v", err)
	}
	appendFile(t, path, "b1\n")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	data, _, err := s.Next(ctx)
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("回退轮询后应读到 b1，data=%q err=%v", data, err)
	}
}

func TestOverflowRescanRelocatesPending(t *testing.T) {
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

	fw := newFakeWatcher()
	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(time.Second))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	s2.newWatcher = func(root, file string) (fileWatcher, error) { return fw, nil }
	defer s2.Close()
	if err := s2.Resume(cA); err != nil {
		t.Fatalf("Resume s2: %v", err)
	}
	if len(s2.pending) != 1 || s2.pending[0].f != nil {
		t.Fatalf("恢复后的 pending 应只有一个尚未打开的 B：%+v", s2.pending)
	}

	// B 被改名成 B.1，路径出现 C；inotify 队列溢出后必须全量重扫，
	// 把 pending B 的路径提示刷新到新位置，且不丢 pending。
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")
	fw.emitOverflow()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, _, _ = s2.Next(ctx)
	s2.mu.Lock()
	defer s2.mu.Unlock()
	if len(s2.pending) == 0 {
		t.Fatal("溢出重扫后 pending 队列不应丢失")
	}
	if s2.pending[0].path != path+".1" {
		t.Fatalf("溢出重扫后 pending B 的路径提示 = %q，期望 %q",
			s2.pending[0].path, path+".1")
	}
}

func TestInotifyEventTriggersDiscoveryFasterThanPoll(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify 只在 Linux 可用")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")

	s, err := New("inst", path, 5*time.Second, 1024, 1<<20,
		WithStateDir(t.TempDir()), WithDrainWindow(50*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if s.watcher == nil || s.watcherDisabled {
		t.Skip("当前环境 inotify 不可用")
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next A: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		_, _, _ = s.Next(ctx)
		close(done)
	}()

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if r, _ := s.Counters(); r >= 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if r, _ := s.Counters(); r < 1 {
		t.Fatal("inotify 应触发 B 的发现（轮询间隔是 5 秒）")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("取消后 Next 未退出")
	}
}

func TestInotifyCloseReturns(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify 只在 Linux 可用")
	}
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a1\n")
	s, err := New("inst", path, time.Millisecond, 1024, 1<<20)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}
	start := time.Now()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Close 耗时 %v，watcher goroutine 可能没有及时 join", elapsed)
	}
	if _, _, err := s.Next(context.Background()); !errors.Is(err, source.ErrSourceGone) {
		t.Fatalf("Close 后 Next 应返回 ErrSourceGone，实际 %v", err)
	}
}
