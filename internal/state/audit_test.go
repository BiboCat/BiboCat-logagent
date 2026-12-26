package state

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAuditSchema(t *testing.T) {
	d := t.TempDir()
	if e := os.Chmod(d, 0700); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(d, "state.log")
	if e := os.WriteFile(p, []byte("{\"v\":2}\n"), 0600); e != nil {
		t.Fatal(e)
	}
	s, e := OpenFileStore(d)
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Load()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if e == nil && len(b) == 0 {
		t.Error("unknown version truncated to zero without error")
	}
}
