// Package durable 提供“让目录项真正落盘”的小工具。
//
// 为什么需要它：fsync 一个文件只保证文件数据与元数据落盘，不保证
// “这个文件名出现在父目录里”。新建文件（recorder / state.log）或
// rename 出正式文件（file sink）之后，必须再 fsync 父目录，否则
// 掉电重启后可能出现“已经 ack，但文件不存在”。
package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// SyncDir fsync 一个目录。
//
// 某些文件系统（或非 Linux 平台）不支持对目录 fsync，会返回 EINVAL。
// 这种情况按“平台不支持”降级，不阻塞主流程；Linux 的 ext4/xfs/btrfs
// 会正常执行。
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("durable: open dir %s: %w", dir, err)
	}
	defer d.Close()

	if err := d.Sync(); err != nil {
		if errors.Is(err, os.ErrInvalid) {
			return nil
		}
		return fmt.Errorf("durable: fsync dir %s: %w", dir, err)
	}
	return nil
}

// SyncParent fsync path 的父目录。
func SyncParent(path string) error {
	return SyncDir(filepath.Dir(path))
}
