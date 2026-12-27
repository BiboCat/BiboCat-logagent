package state

import (
	"bytes"
	"io"
	"logagent/internal/durable"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

type auditReader struct{ *os.File }

func (r auditReader) Read(p []byte) (int, error) {
	n, e := r.File.Read(p[:5])
	if e != nil {
		return n, e
	}
	return n, syscall.EIO
}
func TestAuditReadEIO(t *testing.T) {
	d := t.TempDir()
	if e := os.Chmod(d, 0700); e != nil {
		t.Fatal(e)
	}
	s, e := OpenFileStore(d)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Append(Position{Stream: "test", Offset: 8}); e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(d, "state.log")
	before, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	f, e := os.OpenFile(path, os.O_RDWR, 0)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	err := durable.ScanLines(auditReader{f}, true, func([]byte, *io.SectionReader) error { return nil })
	after, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	if err == nil || !bytes.Equal(before, after) {
		t.Fatalf("injected EIO, Load err=%v size %d -> %d", err, len(before), len(after))
	}
}
