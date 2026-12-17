package logfile

import "sync"

// wakeEvent 只是“可以醒来重新检查一次”的通知，不携带任何读取决定。
// overflow 表示 inotify 队列溢出，需要做一次目录树重扫。
type wakeEvent struct {
	overflow bool
}

// fileWatcher 是 inotify 的最小抽象：只提供唤醒，不参与正确性判断。
type fileWatcher interface {
	Events() <-chan wakeEvent
	WatchFile(path string) error
	// TakeOverflow 消费一次“队列溢出”标记。溢出事件可能被合并，所以
	// 用独立标记而不是只靠事件通道，保证全量重扫不会漏掉。
	TakeOverflow() bool
	Close()
}

// ensureWatcherLocked 在第一次成功定位当前文件后尝试启动 inotify。
// 初始化失败只告警并退化为纯轮询，不影响读取正确性。
func (s *Source) ensureWatcherLocked() {
	s.watcherOnce.Do(func() {
		if s.newWatcher == nil {
			s.newWatcher = newFileWatcher
		}
		root := searchRootFor(s.path)
		current := s.curPath
		if current == "" {
			current = s.path
		}
		w, err := s.newWatcher(root, current)
		if err != nil {
			s.warn("inotify unavailable; falling back to polling",
				"path", s.path, "err", err)
			s.watcherDisabled = true
			return
		}
		s.watcher = w
		s.wakeCh = w.Events()
	})
}

func (s *Source) watchCurrentLocked() {
	if s.watcher == nil {
		return
	}
	path := s.curPath
	if path == "" {
		path = s.path
	}
	if err := s.watcher.WatchFile(path); err != nil {
		s.warn("inotify watch current file failed; continuing with polling",
			"path", path, "err", err)
	}
}

// handleOverflowLocked 在 IN_Q_OVERFLOW 后做一次重扫：把尚未打开的
// pending 重新按身份定位，刷新路径提示。重扫本身不读取数据、不推进 ack。
func (s *Source) handleOverflowLocked() {
	s.warn("inotify queue overflow; rescanning source directory tree", "path", s.path)
	for _, p := range s.pending {
		if p.f != nil {
			continue
		}
		loc, err := s.locatePendingLocked(p)
		if err != nil {
			s.warn("pending file cannot be relocated during overflow rescan",
				"path", p.path, "err", err)
			continue
		}
		p.f = loc.f
		p.dev, p.ino, p.idOK = loc.dev, loc.ino, loc.idOK
		p.head, p.headLen = loc.head, loc.headLen
		p.path = loc.path
		s.updateJournalPathForEntryLocked(pinnedToEntry(p), p.path)
	}
}

// stopWatcherLocked 关闭 watcher 并 join 其读取 goroutine。
func (s *Source) stopWatcherLocked() {
	if s.watcher == nil {
		return
	}
	s.watcher.Close()
	s.watcher = nil
	s.wakeCh = nil
}

// noopWatcher 用于测试/占位。
type noopWatcher struct {
	once sync.Once
	ch   chan wakeEvent
}

func newNoopWatcher() *noopWatcher { return &noopWatcher{ch: make(chan wakeEvent, 1)} }

func (w *noopWatcher) Events() <-chan wakeEvent { return w.ch }
func (w *noopWatcher) WatchFile(string) error   { return nil }
func (w *noopWatcher) TakeOverflow() bool       { return false }
func (w *noopWatcher) Close()                   { w.once.Do(func() {}) }
