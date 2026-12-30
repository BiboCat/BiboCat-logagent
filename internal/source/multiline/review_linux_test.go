package multiline

import (
	"context"
	"logagent/internal/source"
	"logagent/internal/source/logfile"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestReviewLinuxNatural(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "app")
	if _, e := Prepare(d); e != nil {
		t.Fatal(e)
	}
	first := "S" + strings.Repeat("x", 65534) + "\n"
	if e := os.WriteFile(p, []byte(first+"cont\nS2\n"), 0600); e != nil {
		t.Fatal(e)
	}
	read := func(slow bool) source.RecordEntry {
		s, e := logfile.New("app", p, time.Millisecond, 65536, 1<<20, logfile.WithStateDir(d))
		if e != nil {
			t.Fatal(e)
		}
		w, e := New(&delayedLines{Source: s, slow: slow}, WithPattern(regexp.MustCompile("^S")), WithStateDir(d), WithTimeout(80*time.Millisecond))
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		if e = w.Resume(""); e != nil {
			t.Fatal(e)
		}
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		r, e := w.NextRecords(c)
		if e != nil || len(r) != 1 {
			t.Fatal(e, len(r))
		}
		return r[0]
	}
	a := read(false)
	b := read(true)
	if a.Width != 65541 || a.EndKey != b.EndKey || string(a.Data) != string(b.Data) {
		t.Errorf("end %s -> %s, width %d -> %d", a.EndKey, b.EndKey, a.Width, b.Width)
	}
}
