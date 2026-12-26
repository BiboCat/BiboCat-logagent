//go:build linux

package logfile

import (
	"context"
	"errors"
	"logagent/internal/source"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAuditRestartRewrite(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "app")
	put := func(v string) {
		if e := os.WriteFile(p, []byte(v), 0600); e != nil {
			t.Fatal(e)
		}
	}
	open := func() *Source {
		s, e := New("audit", p, 5*time.Millisecond, 1024, 1024, WithStateDir(d), WithDrainWindow(40*time.Millisecond))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	ctx, c := context.WithTimeout(context.Background(), time.Second)
	defer c()
	read := func(s *Source) source.Cursor {
		l, e := s.NextLines(ctx)
		if e != nil || len(l) != 1 {
			t.Fatalf("read %v %v", l, e)
		}
		return l[0].End
	}
	put("original\n")
	s := open()
	if e := s.Resume(""); e != nil {
		t.Fatal(e)
	}
	a := read(s)
	s.Close()
	put("b\n")
	s = open()
	e := s.Resume(a)
	if !errors.Is(e, source.ErrTruncated) && !errors.Is(e, source.ErrReset) {
		t.Fatal(e)
	}
	if _, e := s.StartEpoch(ctx); e != nil {
		t.Fatal(e)
	}
	b := read(s)
	s.Close()
	s = open()
	if e := s.Resume(b); e != nil {
		t.Fatal(e)
	}
	t.Logf("journal=%d pending=%d", len(s.journal.entries), len(s.pending))
	short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	defer stop()
	_, e = s.NextLines(short)
	if errors.Is(e, source.ErrReset) {
		if _, e := s.StartEpoch(ctx); e != nil {
			t.Fatal(e)
		}
		l, e := s.NextLines(ctx)
		if e != nil {
			t.Fatal(e)
		}
		t.Fatalf("unchanged file re-emitted under new epoch: %q", l[0].Data)
	}
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
}
func TestAuditEmptyResumeWatcher(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "app")
	if e := os.WriteFile(p, nil, 0600); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		s, e := New("a", p, time.Second, 512, 1024, WithStateDir(d))
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		if e = s.Resume(""); e != nil {
			t.Fatal(e)
		}
		if s.watcher == nil {
			t.Fatalf("startup #%d no watcher, disabled=%v", i+1, s.watcherDisabled)
		}
		if i == 1 {
			ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
			defer cancel()
			ready := make(chan struct{})
			s.testAfterSnapshot = func() { s.testAfterSnapshot = nil; close(ready) }
			done := make(chan error, 1)
			go func() {
				select {
				case <-ready:
					done <- os.WriteFile(p, []byte("event\n"), 0600)
				case <-ctx.Done():
					done <- ctx.Err()
				}
			}()
			lines, e := s.NextLines(ctx)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if e != nil || len(lines) != 1 || string(lines[0].Data) != "event\n" {
				t.Fatalf("event %v %v", lines, e)
			}
		}
		s.Close()
	}
}

func TestPendingFirstWatcher(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "app")
	writeFile(t, p, "first\n")
	open := func() *Source {
		s, e := New("wake", p, 3*time.Second, 512, 1024, WithStateDir(d))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	s := open()
	if e := s.Resume(""); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	lines, e := s.NextLines(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(p, p+".old"); e != nil {
		t.Fatal(e)
	}
	writeFile(t, p, "")
	s.mu.Lock()
	e = s.checkLocked()
	s.mu.Unlock()
	if e != nil {
		t.Fatal(e)
	}
	s.Close()
	if e = os.Remove(p + ".old"); e != nil {
		t.Fatal(e)
	}
	s = open()
	if e = s.Resume(lines[0].End); !errors.Is(e, source.ErrReset) {
		t.Fatal(e)
	}
	if _, e = s.StartEpoch(ctx); e != nil {
		t.Fatal(e)
	}
	if s.watcher == nil {
		t.Fatal("watcher missing on first takeover")
	}
	ready := make(chan struct{})
	s.testAfterSnapshot = func() { s.testAfterSnapshot = nil; close(ready) }
	done := make(chan error, 1)
	go func() {
		select {
		case <-ready:
			done <- os.WriteFile(p, []byte("second\n"), 0600)
		case <-ctx.Done():
			done <- ctx.Err()
		}
	}()
	lines, e = s.NextLines(ctx)
	if x := <-done; x != nil {
		t.Fatal(x)
	}
	if e != nil || len(lines) != 1 || string(lines[0].Data) != "second\n" {
		t.Fatal(lines, e)
	}
}
