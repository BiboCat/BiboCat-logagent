//go:build !linux

package logfile

import "errors"

// 目标平台是 Linux；非 Linux 只保留编译通过和轮询兜底，不提供 inotify。
func newFileWatcher(root, file string) (fileWatcher, error) {
	return nil, errors.New("inotify is only available on Linux")
}
