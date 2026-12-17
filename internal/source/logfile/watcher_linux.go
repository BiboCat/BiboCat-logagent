//go:build linux

package logfile

import (
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// inotifyWatcher 只做“事件唤醒 + 溢出标记”。所有正确性判断仍由轮询、
// 身份比较和交接日志完成；事件丢失最多让下一次读取晚一个轮询间隔。
type inotifyWatcher struct {
	fd     int
	events chan wakeEvent
	stop   chan struct{}
	done   chan struct{}

	mu       sync.Mutex
	fileWD   int
	overflow atomic.Bool
	once     sync.Once
}

const (
	dirMask  = syscall.IN_CREATE | syscall.IN_MOVED_TO | syscall.IN_MOVED_FROM | syscall.IN_DELETE | syscall.IN_ATTRIB
	fileMask = syscall.IN_MODIFY | syscall.IN_CLOSE_WRITE | syscall.IN_ATTRIB |
		syscall.IN_MOVE_SELF | syscall.IN_DELETE_SELF
)

func newFileWatcher(root, file string) (fileWatcher, error) {
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("inotify init: %w", err)
	}
	w := &inotifyWatcher{
		fd:     fd,
		events: make(chan wakeEvent, 1),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		fileWD: -1,
	}
	if _, err := syscall.InotifyAddWatch(fd, root, dirMask); err != nil {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("inotify watch dir %s: %w", root, err)
	}
	if file != "" {
		if wd, err := syscall.InotifyAddWatch(fd, file, fileMask); err == nil {
			w.fileWD = wd
		}
	}
	go w.loop()
	return w, nil
}

func (w *inotifyWatcher) Events() <-chan wakeEvent { return w.events }

func (w *inotifyWatcher) TakeOverflow() bool { return w.overflow.Swap(false) }

func (w *inotifyWatcher) WatchFile(path string) error {
	if path == "" {
		return nil
	}
	wd, err := syscall.InotifyAddWatch(w.fd, path, fileMask)
	if err != nil {
		return err
	}
	w.mu.Lock()
	if w.fileWD >= 0 && w.fileWD != wd {
		_, _ = syscall.InotifyRmWatch(w.fd, uint32(w.fileWD))
	}
	w.fileWD = wd
	w.mu.Unlock()
	return nil
}

func (w *inotifyWatcher) Close() {
	w.once.Do(func() {
		close(w.stop)
		<-w.done
		_ = syscall.Close(w.fd)
	})
}

func (w *inotifyWatcher) notify(overflow bool) {
	if overflow {
		w.overflow.Store(true)
	}
	select {
	case w.events <- wakeEvent{overflow: overflow}:
	default:
	}
}

func (w *inotifyWatcher) loop() {
	defer close(w.done)
	buf := make([]byte, 64*1024)
	for {
		select {
		case <-w.stop:
			return
		default:
		}
		n, err := syscall.Read(w.fd, buf)
		if n > 0 {
			overflow := false
			for off := 0; off+syscall.SizeofInotifyEvent <= n; {
				ev := (*syscall.InotifyEvent)(unsafe.Pointer(&buf[off]))
				if ev.Mask&syscall.IN_Q_OVERFLOW != 0 {
					overflow = true
				}
				off += syscall.SizeofInotifyEvent + int(ev.Len)
			}
			if overflow {
				w.notify(true)
			} else {
				w.notify(false)
			}
			continue
		}
		if err == syscall.EINTR {
			continue
		}
		if err != nil && err != syscall.EAGAIN && err != syscall.EWOULDBLOCK {
			// 读取失败（例如 watch 被内核移除）时不要退出进程：
			// 这里只停止唤醒，正确性由轮询兜底。真正的关闭由 Close 处理。
			return
		}
		select {
		case <-w.stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}
