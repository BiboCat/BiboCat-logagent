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
	"syscall"
)

// SyncDir fsync 一个目录。
//
// 某些文件系统（或非 Linux 平台）不支持对目录 fsync，会返回 EINVAL。
// 这种情况按“平台不支持”降级，不阻塞主流程；Linux 的 ext4/xfs/btrfs
// 会正常执行。
//
// 注意：syscall.EINVAL 不是 os.ErrInvalid（后者是 os 包自己的哨兵错误），
// errors.Is(syscall.EINVAL, os.ErrInvalid) 为 false；只检查 os.ErrInvalid
// 会让降级分支永远不生效，因此这里同时检查两者。
func SyncDir(dir string) error {
	return syncDir(dir, func(f *os.File) error { return f.Sync() })
}

// syncDir 把 fsync 动作抽出来，便于测试用返回 EINVAL 的替身验证降级。
func syncDir(dir string, sync func(*os.File) error) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("durable: open dir %s: %w", dir, err)
	}
	defer d.Close()

	if err := sync(d); err != nil {
		if errors.Is(err, os.ErrInvalid) || errors.Is(err, syscall.EINVAL) {
			return nil
		}
		return fmt.Errorf("durable: fsync dir %s: %w", dir, err)
	}
	return nil
}

// EnsureDir 创建目录（含缺失的父级），并把目录链上新建的每一级落盘。
//
// 只 fsync 最终目录是不够的：如果 a 和 a/b 都是这次新建的，掉电后
// "a" 这个目录项本身可能消失，a/b 里的文件也就一起不可达。因此从
// 最浅的新建层开始，逐级同步新建目录及其父目录，使新增目录项持久化。
//
// created 表示本次是否创建了至少一级目录。
func EnsureDir(dir string, perm os.FileMode) (created bool, err error) {
	if dir == "" {
		return false, errors.New("durable: empty dir")
	}
	dir = filepath.Clean(dir)

	var missing []string
	p := dir
	for {
		info, statErr := os.Stat(p)
		if statErr == nil {
			if !info.IsDir() {
				return false, fmt.Errorf("durable: %s is not a directory", p)
			}
			break
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return false, fmt.Errorf("durable: stat %s: %w", p, statErr)
		}
		missing = append(missing, p)
		parent := filepath.Dir(p)
		if parent == p {
			break
		}
		p = parent
	}
	if len(missing) == 0 {
		return false, nil
	}

	if err := os.MkdirAll(dir, perm); err != nil {
		return false, fmt.Errorf("durable: mkdir %s: %w", dir, err)
	}
	// missing 目前是最深到最浅；反向遍历即从最浅的新建层开始。
	for i := len(missing) - 1; i >= 0; i-- {
		level := missing[i]
		if err := SyncParent(level); err != nil {
			return true, err
		}
		if err := SyncDir(level); err != nil {
			return true, err
		}
	}
	return true, nil
}

// SyncParent fsync path 的父目录。
func SyncParent(path string) error {
	return SyncDir(filepath.Dir(path))
}
