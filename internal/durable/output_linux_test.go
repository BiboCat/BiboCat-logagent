package durable

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func privateRoot(t *testing.T) *os.File {
	t.Helper()
	p := t.TempDir()
	if e := os.Chmod(p, 0700); e != nil {
		t.Fatal(e)
	}
	f, e := OutputRoot(p, true)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { f.Close() })
	return f
}
func TestShardReplacement(t *testing.T) {
	for _, point := range []string{"create", "rename", "dir-sync"} {
		t.Run(point, func(t *testing.T) {
			f := privateRoot(t)
			p := filepath.Join(f.Name(), "ab")
			e := publishOutput(f, "abcd", []byte("x"), func(stage string) error {
				if stage != point {
					return nil
				}
				if e := os.Rename(p, p+".old"); e != nil {
					t.Fatal(e)
				}
				return os.Mkdir(p, 0700)
			})
			if !errors.Is(e, ErrUnsafePath) {
				t.Fatal(e)
			}
			entries, e := os.ReadDir(p)
			if e != nil || len(entries) > 0 {
				t.Fatalf("replacement touched: %v %v", e, entries)
			}
		})
	}
}
func TestPublishRetry(t *testing.T) {
	for _, point := range []string{"create", "write", "file-sync", "rename", "dir-sync"} {
		t.Run(point, func(t *testing.T) {
			f := privateRoot(t)
			data := []byte("complete")
			e := publishOutput(f, "abcd", data, func(stage string) error {
				if point == stage {
					return syscall.EIO
				}
				return nil
			})
			if !errors.Is(e, syscall.EIO) {
				t.Fatal(e)
			}
			if e = PublishOutput(f, "abcd", data); e != nil {
				t.Fatal(e)
			}
			p := filepath.Join(f.Name(), "ab")
			entries, e := os.ReadDir(p)
			if e != nil || len(entries) != 1 {
				t.Fatalf("retry: %v %v", e, entries)
			}
			b, e := os.ReadFile(filepath.Join(p, "abcd.json"))
			if e != nil || !bytes.Equal(b, data) {
				t.Fatal(e)
			}
		})
	}
}
func TestUnsafeExistingOutput(t *testing.T) {
	for _, kind := range []string{"symlink", "hardlink", "mode", "dir", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			f := privateRoot(t)
			p := filepath.Join(f.Name(), "ab")
			if e := os.Mkdir(p, 0700); e != nil {
				t.Fatal(e)
			}
			target := filepath.Join(p, "abcd.json")
			sentinel := filepath.Join(f.Name(), "sentinel")
			if e := os.WriteFile(sentinel, []byte("old"), 0600); e != nil {
				t.Fatal(e)
			}
			var e error
			switch kind {
			case "symlink":
				e = os.Symlink(sentinel, target)
			case "hardlink":
				e = os.Link(sentinel, target)
			case "mode":
				e = os.WriteFile(target, nil, 0600)
				if e == nil {
					e = os.Chmod(target, 0644)
				}
			case "dir":
				e = os.Mkdir(target, 0700)
			case "fifo":
				e = syscall.Mkfifo(target, 0600)
			}
			if e != nil {
				t.Fatal(e)
			}
			before, e := os.Lstat(target)
			if e != nil {
				t.Fatal(e)
			}
			if e = PublishOutput(f, "abcd", []byte("new")); !errors.Is(e, ErrUnsafePath) {
				t.Fatal(e)
			}
			after, e := os.Lstat(target)
			if e != nil || !os.SameFile(before, after) {
				t.Fatal("unsafe target replaced")
			}
		})
	}
}
