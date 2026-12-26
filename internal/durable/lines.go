package durable

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
)

type LineFile interface {
	io.Reader
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
}

// Tail 保存一次成功扫描的文件身份和完整行末位置。Apply 前仍要复核。
type Tail struct {
	info os.FileInfo
	good int64
}

func (t *Tail) Inspect(f LineFile, check func([]byte) error) error {
	*t = Tail{}
	before, e := f.Stat()
	if e != nil {
		return fmt.Errorf("stat: %w", e)
	}
	br := bufio.NewReader(f)
	var good int64
	for {
		line, e := br.ReadBytes('\n')
		if e != nil {
			if !errors.Is(e, io.EOF) {
				return fmt.Errorf("read: %w", e)
			}
			fi, e := f.Stat()
			if e != nil {
				return fmt.Errorf("stat: %w", e)
			}
			if fi.Size() != good+int64(len(line)) || !unchanged(before, fi) {
				return fmt.Errorf("file changed during scan")
			}
			*t = Tail{fi, good}
			return nil
		}
		if e = check(line); e != nil {
			return fmt.Errorf("byte %d: %w", good, e)
		}
		good += int64(len(line))
	}
}
func unchanged(a, b os.FileInfo) bool {
	return a != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}
func (t Tail) Apply(f LineFile) error {
	fi, e := f.Stat()
	if e != nil {
		return fmt.Errorf("stat: %w", e)
	}
	if !unchanged(t.info, fi) {
		return fmt.Errorf("file changed since inspection")
	}
	if file, ok := f.(*os.File); ok {
		if e = Verify(file); e != nil {
			return e
		}
	}
	if t.good == fi.Size() {
		return nil
	}
	if e = f.Truncate(t.good); e != nil {
		return fmt.Errorf("truncate at %d: %w", t.good, e)
	}
	if e = f.Sync(); e != nil {
		return fmt.Errorf("truncated at %d but sync failed: %w", t.good, e)
	}
	return nil
}
func ScanLines(f LineFile, repair bool, check func([]byte) error) error {
	var t Tail
	if e := t.Inspect(f, check); e != nil {
		return e
	}
	if repair {
		return t.Apply(f)
	}
	return nil
}
