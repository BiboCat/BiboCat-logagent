package durable

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// NoLinks 在创建前检查已存在的祖先路径；共享父目录允许使用公开权限。
func NoLinks(path string) error {
	p, e := filepath.Abs(path)
	if e != nil {
		return e
	}
	for ; p != "/"; p = filepath.Dir(p) {
		fi, e := os.Lstat(p)
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return e
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s: symlink not allowed", p)
		}
	}
	return nil
}
func check(path string, fi os.FileInfo, dir bool) error {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%s: wrong owner", path)
	}
	mode := os.FileMode(0600)
	if dir {
		mode = 0700
	}
	if (dir && !fi.IsDir()) || (!dir && (!fi.Mode().IsRegular() || st.Nlink != 1)) {
		return fmt.Errorf("%s: unsafe type or link count", path)
	}
	if fi.Mode().Perm() != mode || fi.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
		return fmt.Errorf("%s: mode %o, want %04o", path, fi.Mode(), mode)
	}
	return nil
}
func Check(path string, dir bool) error {
	if e := NoLinks(path); e != nil {
		return e
	}
	fi, e := os.Lstat(path)
	if errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	return check(path, fi, dir)
}
func Verify(f *os.File) error {
	info, e := f.Stat()
	if e != nil {
		return e
	}
	if e = check(f.Name(), info, false); e != nil {
		return e
	}
	if e = NoLinks(f.Name()); e != nil {
		return e
	}
	path, e := os.Lstat(f.Name())
	if e != nil {
		return e
	}
	if !os.SameFile(info, path) {
		return fmt.Errorf("%s: file replaced", f.Name())
	}
	return nil
}

// OpenPrivate 从固定根目录逐级打开，不跟随符号链接；Verify 通过前不截断。
func OpenPrivate(path string, flags int, mode os.FileMode) (*os.File, error) {
	if e := Check(path, false); e != nil {
		return nil, e
	}
	before, e := os.Lstat(path)
	if errors.Is(e, os.ErrNotExist) && flags&os.O_CREATE != 0 {
		flags |= os.O_EXCL
	} else if e != nil {
		return nil, e
	}
	abs, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}
	const openPath = 0x200000 // Linux O_PATH
	parent, e := os.Open("/")
	if e != nil {
		return nil, e
	}
	for _, part := range strings.Split(filepath.Dir(abs), "/") {
		if part == "" {
			continue
		}
		fd, e := syscall.Openat(int(parent.Fd()), part, syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|openPath, 0)
		parent.Close()
		if e != nil {
			return nil, &os.PathError{Op: "open parent", Path: path, Err: e}
		}
		parent = os.NewFile(uintptr(fd), part)
	}
	defer parent.Close()
	fd, e := syscall.Openat(int(parent.Fd()), filepath.Base(abs), flags&^os.O_TRUNC|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, uint32(mode))
	if e != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: e}
	}
	f := os.NewFile(uintptr(fd), path)
	if e = Verify(f); e != nil {
		f.Close()
		return nil, e
	}
	info, e := f.Stat()
	if e != nil || before != nil && !os.SameFile(before, info) {
		f.Close()
		return nil, fmt.Errorf("%s: replaced before open", path)
	}
	return f, nil
}
func ReadPrivate(path string) ([]byte, error) {
	f, e := OpenPrivate(path, os.O_RDONLY, 0)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	return io.ReadAll(f)
}
func Lock(dir string) (*os.File, error) {
	if e := Check(dir, true); e != nil {
		return nil, e
	}
	if _, e := EnsureDir(dir, 0700); e != nil {
		return nil, e
	}
	if e := Check(dir, true); e != nil {
		return nil, e
	}
	f, e := OpenPrivate(filepath.Join(dir, "agent.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		f.Close()
		return nil, fmt.Errorf("lock %s: %w", dir, e)
	}
	if e = Verify(f); e != nil {
		f.Close()
		return nil, e
	}
	return f, nil
}
func OpenRegular(path string) (*os.File, error) {
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil, e
	}
	fi, e := f.Stat()
	if e != nil {
		f.Close()
		return nil, e
	}
	if !fi.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%s: not a regular file", path)
	}
	return f, nil
}
