//go:build linux

package dlq

import (
	"os"
	"syscall"
)

// openNoFollow 让文件打开拒绝最终一级符号链接。
const openNoFollow = syscall.O_NOFOLLOW

// fileOwnerUID 返回文件属主的数字 uid。
func fileOwnerUID(fi os.FileInfo) (int, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return int(st.Uid), true
}
