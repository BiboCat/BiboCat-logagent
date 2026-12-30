package durable

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
)

const scanBlock = 64 << 10

type LineFile interface {
	io.Reader
	io.ReaderAt
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
}

// Tail 保存一次成功扫描的文件身份和完整行末位置。Apply 前仍要复核。
type Tail struct {
	info os.FileInfo
	good int64
}

// Inspect passes short lines directly. For long lines the callback receives only a bounded view into the original file.
func (t *Tail) Inspect(f LineFile, check func([]byte, *io.SectionReader) error) error {
	*t = Tail{}
	before, e := f.Stat()
	if e != nil {
		return fmt.Errorf("stat: %w", e)
	}
	br := bufio.NewReaderSize(f, scanBlock)
	var offset int64
	var short bytes.Buffer
	var good int64
	for {
		part, e := br.ReadSlice('\n')
		offset += int64(len(part))
		if offset-good <= scanBlock {
			short.Write(part)
		}
		if e == bufio.ErrBufferFull {
			continue
		}
		if e != nil {
			if !errors.Is(e, io.EOF) {
				return fmt.Errorf("read: %w", e)
			}
			fi, e := f.Stat()
			if e != nil {
				return fmt.Errorf("stat: %w", e)
			}
			if fi.Size() != offset || !unchanged(before, fi) {
				return fmt.Errorf("file changed during scan")
			}
			*t = Tail{fi, good}
			return nil
		}
		var line []byte
		if offset-good <= scanBlock {
			line = short.Bytes()
		}
		if e = check(line, io.NewSectionReader(f, good, offset-good)); e != nil {
			return fmt.Errorf("byte %d: %w", good, e)
		}
		good = offset
		short.Reset()
	}
}
func unchanged(a, b os.FileInfo) bool {
	return a != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}
func (t Tail) Apply(f LineFile) error { return t.apply(f, false) }

// ApplyAndSync 在发布恢复进度前同步完整末行。残尾截断只同步一次。
func (t Tail) ApplyAndSync(f LineFile) error { return t.apply(f, true) }

func (t Tail) apply(f LineFile, syncClean bool) error {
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
		if syncClean {
			if err := f.Sync(); err != nil {
				return fmt.Errorf("sync recovered state: %w", err)
			}
		}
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
func ScanLines(f LineFile, repair bool, check func([]byte, *io.SectionReader) error) error {
	var t Tail
	if e := t.Inspect(f, check); e != nil {
		return e
	}
	if repair {
		return t.Apply(f)
	}
	return nil
}
