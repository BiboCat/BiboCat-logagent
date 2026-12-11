//go:build linux

package logfile

import (
	"os"
	"syscall"
)

// fileIdentity 返回文件的 (设备号, inode 号)。
//
// 这两个数字一起才构成"文件身份"。只比 inode 是不够的：不同设备上
// 可以有相同的 inode 号。
//
// ok=false 表示当前平台不支持——调用方必须能优雅降级，
// 而不是把"拿不到身份"当成"文件变了"。
func fileIdentity(fi os.FileInfo) (dev, ino uint64, ok bool) {
	st, k := fi.Sys().(*syscall.Stat_t)
	if !k {
		return 0, 0, false
	}
	return uint64(st.Dev), uint64(st.Ino), true
}
