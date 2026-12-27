package state

import (
	"bytes"
	"logagent/internal/record"
	"logagent/internal/source"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLargePositionCRC(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s := mustOpenStore(t, dir)
	p := Position{Stream: record.StreamID(strings.Repeat("流🚀", 12000)), Cursor: source.Cursor(strings.Repeat("转义\n\"<&🚀", 50000)), Offset: 8}
	if e := s.Append(p); e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	s = mustOpenStore(t, dir)
	defer s.Close()
	got, e := s.Inspect()
	if e != nil || got[p.Stream].Cursor != p.Cursor {
		t.Fatalf("roundtrip: %v", e)
	}
	path := filepath.Join(dir, "state.log")
	b, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	b = bytes.Replace(b, []byte("转义"), []byte("修改"), 1)
	if e = os.WriteFile(path, b, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Inspect(); e == nil {
		t.Fatal("accepted corrupted cursor")
	}
}
