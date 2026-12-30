//go:build linux

package logfile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestR04RecoveredLag(t *testing.T) {
	dir := t.TempDir()
	makeFile := func(name string, size int) (*os.File, *pinnedFile) {
		t.Helper()
		f, e := os.Create(filepath.Join(dir, name))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { f.Close() })
		if e = f.Truncate(int64(size)); e != nil {
			t.Fatal(e)
		}
		fi, e := f.Stat()
		if e != nil {
			t.Fatal(e)
		}
		dev, ino, ok := fileIdentity(fi)
		if !ok {
			t.Fatal("missing identity")
		}
		return f, &pinnedFile{dev: dev, ino: ino, idOK: true, path: f.Name()}
	}
	a, _ := makeFile("A", 0)
	fb, b := makeFile("app.1", 8192)
	_, c := makeFile("app", 2)
	s := &Source{f: a, pending: []*pinnedFile{b, c}}
	check := func(stage string, known bool) {
		t.Helper()
		s.refreshLagLocked()
		n, ok := s.LagBytes()
		if ok != known || ok && n != 8194 {
			t.Errorf("%s: got (%d,%v), want known=%v and 8194 if known", stage, n, ok, known)
		}
	}
	check("matching", true)
	b.dev++
	check("different device", false)
	b.dev--
	b.idOK = false
	check("no identity", false)
	b.idOK = true
	b.path = c.path
	check("reused path", false)
	b.f = fb
	check("pinned descriptor", true)
}
