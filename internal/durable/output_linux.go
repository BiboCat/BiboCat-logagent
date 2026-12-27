package durable

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var ErrUnsafePath = errors.New("unsafe output path")

func MultipleLinks(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Nlink > 1
}
func unsafePath(p string, e error) error { return fmt.Errorf("%w: %s: %w", ErrUnsafePath, p, e) }
func childDir(parent *os.File, name string, create, sticky bool) (*os.File, error) {
	path := filepath.Join(parent.Name(), name)
	fd := int(parent.Fd())
	for {
		n, e := syscall.Openat(fd, name, syscall.O_CLOEXEC|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
		if e == nil {
			return os.NewFile(uintptr(n), path), nil
		}
		if e != syscall.ENOENT {
			if e == syscall.ENOTDIR || e == syscall.ELOOP || e == syscall.EACCES {
				return nil, unsafePath(path, e)
			}
			return nil, os.NewSyscallError("openat "+path, e)
		}
		if sticky {
			return nil, unsafePath(path, errors.New("missing child of shared sticky directory"))
		}
		if !create {
			return nil, nil
		}
		if e = syscall.Mkdirat(fd, name, 0700); e != nil && e != syscall.EEXIST {
			return nil, os.NewSyscallError("mkdirat "+path, e)
		}
		if e = parent.Sync(); e != nil {
			return nil, e
		}
		create = false
	}
}

// Walk from / without following links. A nil result denotes a missing path in check mode.
func OutputRoot(path string, create bool) (*os.File, error) {
	p, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}
	if p == "/" {
		return nil, unsafePath(p, errors.New("invalid output root"))
	}
	f, e := os.Open("/")
	if e != nil {
		return nil, e
	}
	sticky := false
	for _, name := range strings.Split(p[1:], "/") {
		next, err := childDir(f, name, create, sticky)
		f.Close()
		if err != nil || next == nil {
			if err == nil && create {
				return nil, unsafePath(p, os.ErrNotExist)
			}
			return nil, err
		}
		f = next
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, err
		}
		st := fi.Sys().(*syscall.Stat_t)
		sticky = fi.Mode()&os.ModeSticky != 0
		if f.Name() == p {
			err = check(p, fi, true)
		} else if (st.Uid != 0 && st.Uid != uint32(os.Geteuid())) || (!sticky && fi.Mode().Perm()&0022 != 0) {
			err = errors.New("untrusted ancestor")
		}
		if err != nil {
			f.Close()
			return nil, unsafePath(f.Name(), err)
		}
	}
	return f, nil
}
func CheckOutput(path string) error {
	f, e := OutputRoot(path, false)
	if f != nil {
		f.Close()
	}
	return e
}

func verifyDir(f *os.File) error {
	other, e := OutputRoot(f.Name(), false)
	if e != nil {
		return e
	}
	if other == nil {
		return unsafePath(f.Name(), os.ErrNotExist)
	}
	defer other.Close()
	a, e := f.Stat()
	if e != nil {
		return e
	}
	b, e := other.Stat()
	if e != nil {
		return e
	}
	if !os.SameFile(a, b) {
		return unsafePath(f.Name(), errors.New("directory replaced"))
	}
	return nil
}

func outputInfo(dir *os.File, name string) (os.FileInfo, error) {
	const oPath = 0x200000
	path := filepath.Join(dir.Name(), name)
	n, e := syscall.Openat(int(dir.Fd()), name, oPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if e == syscall.ENOENT {
		return nil, nil
	}
	if e != nil {
		return nil, os.NewSyscallError("openat "+path, e)
	}
	f := os.NewFile(uintptr(n), path)
	defer f.Close()
	fi, e := f.Stat()
	if e != nil {
		return nil, e
	}
	if e = check(path, fi, false); e != nil {
		return nil, unsafePath(path, e)
	}
	return fi, nil
}
func matchOutput(dir *os.File, name string, want os.FileInfo) error {
	got, e := outputInfo(dir, name)
	if e != nil {
		return e
	}
	if got == nil && want == nil {
		return nil
	}
	if got == nil || want == nil || !os.SameFile(want, got) {
		return unsafePath(filepath.Join(dir.Name(), name), errors.New("file identity changed"))
	}
	return nil
}

// PublishOutput operates only on a pinned root and shard. id is a hex record key.
func PublishOutput(root *os.File, id string, data []byte) error {
	return publishOutput(root, id, data, nil)
}

func publishOutput(root *os.File, id string, data []byte, barrier func(string) error) error {
	if len(id) < 2 || strings.Trim(id, "0123456789abcdef") != "" {
		return unsafePath(id, errors.New("invalid id"))
	}
	if e := verifyDir(root); e != nil {
		return e
	}
	dir, e := childDir(root, id[:2], true, false)
	if e != nil {
		return e
	}
	if dir == nil {
		return unsafePath(root.Name(), os.ErrNotExist)
	}
	defer dir.Close()
	verify := func() error {
		if e := verifyDir(root); e != nil {
			return e
		}
		return verifyDir(dir)
	}
	if e = verify(); e != nil {
		return e
	}
	if barrier != nil {
		if e = barrier("create"); e != nil {
			return e
		}
		if e = verify(); e != nil {
			return e
		}
	}
	name := id + ".json"
	old, e := outputInfo(dir, name)
	if e != nil {
		return e
	}
	var nonce [16]byte
	if _, e = rand.Read(nonce[:]); e != nil {
		return e
	}
	tmp := fmt.Sprintf(".tmp-%x", nonce)
	fd := int(dir.Fd())
	n, e := syscall.Openat(fd, tmp, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if e != nil {
		return e
	}
	f := os.NewFile(uintptr(n), filepath.Join(dir.Name(), tmp))
	defer func() {
		if f != nil {
			f.Close()
		}
	}()
	fi, e := f.Stat()
	if e != nil {
		return e
	}
	if e = check(f.Name(), fi, false); e != nil {
		return unsafePath(f.Name(), e)
	}
	defer func() {
		if tmp != "" && matchOutput(dir, tmp, fi) == nil {
			syscall.Unlinkat(fd, tmp)
		}
	}()
	if barrier != nil {
		if e = barrier("write"); e != nil {
			return e
		}
	}
	if _, e = f.Write(data); e != nil {
		return e
	}
	if barrier != nil {
		if e = barrier("file-sync"); e != nil {
			return e
		}
	}
	if e = f.Sync(); e != nil {
		return e
	}
	if barrier != nil {
		if e = barrier("rename"); e != nil {
			return e
		}
	}
	if e = f.Close(); e != nil {
		return e
	}
	f = nil
	if e = verify(); e != nil {
		return e
	}
	if e = matchOutput(dir, tmp, fi); e != nil {
		return e
	}
	if e = matchOutput(dir, name, old); e != nil {
		return e
	}
	if e = syscall.Renameat(fd, tmp, fd, name); e != nil {
		return e
	}
	tmp = ""
	if barrier != nil {
		if e = barrier("dir-sync"); e != nil {
			return e
		}
	}
	if e = dir.Sync(); e != nil {
		return e
	}
	if e = verify(); e != nil {
		return e
	}
	return matchOutput(dir, name, fi)
}
