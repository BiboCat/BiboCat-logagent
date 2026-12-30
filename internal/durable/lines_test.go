package durable

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

type failedFile struct {
	*os.File
	fail string
	n    int
}

func (f *failedFile) Read(b []byte) (int, error) {
	if f.fail == "read" {
		copy(b, "a\nbad")
		return f.n, syscall.EIO
	}
	return f.File.Read(b)
}
func (f *failedFile) Stat() (os.FileInfo, error) {
	if f.fail == "stat" {
		return nil, syscall.EIO
	}
	return f.File.Stat()
}
func (f *failedFile) Truncate(n int64) error {
	if f.fail == "truncate" {
		return syscall.EIO
	}
	return f.File.Truncate(n)
}
func (f *failedFile) Sync() error {
	if f.fail == "sync" {
		return syscall.EIO
	}
	return f.File.Sync()
}
func TestScanFailures(t *testing.T) {
	for _, tc := range []struct {
		op string
		n  int
	}{{"read", 0}, {"read", 1}, {"read", 5}, {"stat", 0}, {"truncate", 0}, {"sync", 0}, {"", 0}} {
		t.Run(tc.op, func(t *testing.T) {
			file, e := os.CreateTemp(t.TempDir(), "state")
			if e != nil {
				t.Fatal(e)
			}
			defer file.Close()
			original := []byte("a\nbad")
			if _, e = file.Write(original); e != nil {
				t.Fatal(e)
			}
			file.Seek(0, io.SeekStart)
			e = ScanLines(&failedFile{file, tc.op, tc.n}, true, func([]byte, *io.SectionReader) error { return nil })
			if tc.op != "" && !errors.Is(e, syscall.EIO) || tc.op == "" && e != nil {
				t.Fatal(e)
			}
			got, e := os.ReadFile(file.Name())
			if e != nil {
				t.Fatal(e)
			}
			if tc.op == "sync" || tc.op == "" {
				original = original[:2]
			}
			if !bytes.Equal(got, original) {
				t.Fatalf("%q", got)
			}
		})
	}
}
func TestRefuseReplacementBeforeTruncate(t *testing.T) {
	d := t.TempDir()
	f, e := os.CreateTemp(d, "state")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if _, e = f.WriteString("a\ntail"); e != nil {
		t.Fatal(e)
	}
	f.Seek(0, io.SeekStart)
	old := filepath.Join(d, "old")
	e = ScanLines(f, true, func([]byte, *io.SectionReader) error {
		if e := os.Rename(f.Name(), old); e != nil {
			t.Fatal(e)
		}
		if e := os.WriteFile(f.Name(), []byte("keep"), 0600); e != nil {
			t.Fatal(e)
		}
		return nil
	})
	a, _ := os.ReadFile(old)
	b, _ := os.ReadFile(f.Name())
	if e == nil || string(a) != "a\ntail" || string(b) != "keep" {
		t.Fatal(e, string(a), string(b))
	}
}
func TestSyncRecovery(t *testing.T) {
	for _, raw := range []string{"", "a\n", "a\nb"} {
		f, e := os.CreateTemp(t.TempDir(), "state")
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		if _, e = f.WriteString(raw); e != nil {
			t.Fatal(e)
		}
		if _, e = f.Seek(0, 0); e != nil {
			t.Fatal(e)
		}
		var tail Tail
		if e = tail.Inspect(f, func([]byte, *io.SectionReader) error { return nil }); e != nil {
			t.Fatal(e)
		}
		if e = tail.ApplyAndSync(&failedFile{File: f, fail: "sync"}); !errors.Is(e, syscall.EIO) {
			t.Fatal(raw, e)
		}
	}
}
