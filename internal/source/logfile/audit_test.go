package logfile

import (
	"context"
	"errors"
	"logagent/internal/source"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestAuditDrain(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "app")
	w, e := os.Create(p)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	s, e := New("audit", p, 5*time.Millisecond, 1024, 1024, WithDrainWindow(300*time.Millisecond))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.Resume(""); e != nil {
		t.Fatal(e)
	}
	if runtime.GOOS == "linux" {
		if e = os.Rename(p, p+".1"); e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(p, []byte("new\n"), 0600); e != nil {
			t.Fatal(e)
		}
	} else {
		f, e := os.Create(filepath.Join(d, "new"))
		if e != nil {
			t.Fatal(e)
		}
		s.pending = []*pinnedFile{{f: f, path: f.Name()}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		lines, err := s.NextLines(ctx)
		if err == nil && (len(lines) != 1 || string(lines[0].Data) != "abcdef\n") {
			err = errors.New("wrong data")
		}
		done <- err
	}()
	for _, c := range []byte("abcdef\n") {
		time.Sleep(65 * time.Millisecond)
		if _, e = w.Write([]byte{c}); e != nil {
			t.Fatal(e)
		}
	}
	if e = <-done; e != nil {
		t.Fatalf("expected completed old line, got %v (reset=%t)", e, errors.Is(e, source.ErrReset))
	}
}
func TestAuditFirstRead(t *testing.T) {
	p := filepath.Join(t.TempDir(), "log")
	put := func(v string) {
		if e := os.WriteFile(p, []byte(v), 0600); e != nil {
			t.Fatal(e)
		}
	}
	put("")
	s, e := New("audit", p, 5*time.Millisecond, 1024, 1024)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.Resume(""); e != nil {
		t.Fatal(e)
	}
	s.testAfterSnapshot = func() { s.testAfterSnapshot = nil; put("old\n") }
	s.testAfterRead = func() { s.testAfterRead = nil; put("new\n") }
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lines, e := s.NextLines(ctx)
	if errors.Is(e, source.ErrReset) {
		return
	}
	if e != nil || len(lines) != 1 {
		t.Fatalf("unexpected %v %v", lines, e)
	}
	if string(lines[0].Data) == "old\n" {
		put("new\nnext\n")
		more, err := s.NextLines(ctx)
		if err == nil && len(more) > 0 && string(more[0].Data) == "next\n" {
			t.Errorf("returned old then next, skipped new, cursor=%s", lines[0].End)
		} else if !errors.Is(err, source.ErrReset) {
			t.Logf("next result = %v %v", more, err)
		}
	}
}

func TestShortHeadRace(t *testing.T) {
	for _, rewrite := range []bool{true, false} {
		p := filepath.Join(t.TempDir(), "log")
		if e := os.WriteFile(p, []byte("a\n"), 0600); e != nil {
			t.Fatal(e)
		}
		s, e := New("short", p, time.Millisecond, 64, 1024)
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		if e = s.Resume(""); e != nil {
			t.Fatal(e)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, e = s.NextLines(ctx); e != nil {
			t.Fatal(e)
		}
		write := func(c byte) {
			b := []byte("a\n")
			for len(b) < 63 {
				b = append(b, c)
			}
			if e := os.WriteFile(p, append(b, '\n'), 0600); e != nil {
				t.Fatal(e)
			}
		}
		s.testAfterSnapshot = func() { s.testAfterSnapshot = nil; write('x') }
		if rewrite {
			s.testAfterRead = func() { s.testAfterRead = nil; write('y') }
		}
		lines, e := s.NextLines(ctx)
		if rewrite {
			if !errors.Is(e, source.ErrReset) {
				t.Fatalf("mixed batch %v %v", lines, e)
			}
		} else if e != nil || len(lines) != 1 || lines[0].Width != 62 {
			t.Fatal(lines, e)
		}
	}
}
func TestIdleFragmentDoesNotBlock(t *testing.T) {
	p := filepath.Join(t.TempDir(), "log")
	if e := os.WriteFile(p, []byte("partial"), 0600); e != nil {
		t.Fatal(e)
	}
	s, e := New("fragment", p, time.Millisecond, 64, 1024, WithDrainWindow(35*time.Millisecond))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.Resume(""); e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(p, p+".old"); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(p, []byte("new\n"), 0600); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, e = s.NextLines(ctx); !errors.Is(e, source.ErrReset) {
		t.Fatal(e)
	}
	if _, e = s.StartEpoch(ctx); e != nil {
		t.Fatal(e)
	}
	lines, e := s.NextLines(ctx)
	if e != nil || len(lines) != 1 || string(lines[0].Data) != "new\n" {
		t.Fatal(lines, e)
	}
}
