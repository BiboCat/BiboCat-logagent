package multiline

import (
	"context"
	"logagent/internal/source"
	"logagent/internal/source/logfile"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"
)

type delayedLines struct {
	*logfile.Source
	calls int
	slow  bool
}

func (d *delayedLines) NextLines(ctx context.Context) ([]source.Line, error) {
	d.calls++
	if d.slow && d.calls == 2 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return d.Source.NextLines(ctx)
}
func TestAuditReplayTimeout(t *testing.T) {
	d := t.TempDir()
	if _, err := Prepare(d); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(d, "app")
	if e := os.WriteFile(p, []byte("S1\ncont\n"), 0600); e != nil {
		t.Fatal(e)
	}
	var original source.RecordEntry
	read := func(slow bool) string {
		s, e := logfile.New("a", p, time.Millisecond, 5, 1024, logfile.WithStateDir(d))
		if e != nil {
			t.Fatal(e)
		}
		w, e := New(&delayedLines{Source: s, slow: slow}, WithPattern(regexp.MustCompile("^S")), WithStateDir(d), WithTimeout(50*time.Millisecond))
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		if e = w.Resume(""); e != nil {
			t.Fatal(e)
		}
		ctx, c := context.WithTimeout(context.Background(), time.Second)
		defer c()
		r, e := w.NextRecords(ctx)
		if e != nil || len(r) != 1 {
			t.Fatalf("result %v %v", r, e)
		}
		v := r[0]
		if v.Width != 8 || len(v.Data) != 7 || v.End == "" || v.EndKey == "" {
			t.Fatalf("invalid replay: %+v", v)
		}
		if original.End != "" && (original.End != v.End || original.EndKey != v.EndKey) {
			t.Fatalf("changed end: %+v -> %+v", original, v)
		}
		original = v
		return string(v.Data)
	}
	a := read(false)
	b := read(true)
	c := read(false)
	if a != "S1\ncont" || a != b || a != c {
		t.Fatalf("first=%q delayed=%q normal again=%q", a, b, c)
	}
}
