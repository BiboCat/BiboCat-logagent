//go:build !linux

package logfile

import "os"

// fileIdentity 在非 Linux 平台上不可用。
//
// 这个文件存在的意义是让开发者在 Windows/macOS 上也能 go build 和跑单测，
// 而 CI 与生产只交叉编译 GOOS=linux。目标平台是 Linux，这里的降级不是
// 功能缺失，而是把"平台相关"明确隔离在一个文件里。
func fileIdentity(fi os.FileInfo) (dev, ino uint64, ok bool) {
	return 0, 0, false
}
