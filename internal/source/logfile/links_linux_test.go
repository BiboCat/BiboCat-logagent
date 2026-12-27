package logfile

import (
	"context"
	"errors"
	"logagent/internal/config"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHardLinkOnPending(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a\n")
	cfg := config.Default()
	cfg.Sources = []config.SourceConfig{{Path: path}}
	cfg.StateDir = t.TempDir()
	cfg.Sink.Type = "file"
	cfg.Sink.Dir = filepath.Join(dir, "out")
	create := func() *Source {
		s, e := New("inst", path, time.Millisecond, 1024, 1<<20, WithStateDir(cfg.StateDir), WithSourceCheck(cfg.CheckSource))
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	s := create()
	defer s.Close()
	if e := s.Resume(""); e != nil {
		t.Fatal(e)
	}
	_, cursor, e := s.Next(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(path, path+".1"); e != nil {
		t.Fatal(e)
	}
	writeFile(t, path, "b\n")
	s.mu.Lock()
	e = s.checkLocked()
	s.mu.Unlock()
	if e != nil || len(s.pending) != 1 {
		t.Fatalf("pin: %v", e)
	}
	if e = os.Link(path, path+".link"); e != nil {
		t.Fatal(e)
	}
	s.mu.Lock()
	old := s.f
	e = s.advanceToPendingLocked(0, false)
	s.mu.Unlock()
	if !errors.Is(e, config.ErrInvalid) || s.f != old || len(s.pending) != 1 {
		t.Fatalf("handoff on unsafe fd: %v", e)
	}
	s.Close()
	if e = os.Remove(path + ".link"); e != nil {
		t.Fatal(e)
	}
	if e = os.Link(path+".1", path+".oldlink"); e != nil {
		t.Fatal(e)
	}
	again := create()
	defer again.Close()
	if e = again.Resume(cursor); e == nil {
		t.Fatal("recovered a multi-link old file")
	}
}
func TestHardLinkAfterRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")
	cfg := config.Default()
	cfg.Sources = []config.SourceConfig{{Path: path}}
	cfg.Sink.Type = "file"
	cfg.Sink.Dir = t.TempDir()
	s, e := New("inst", path, time.Millisecond, 1024, 1<<20, WithSourceCheck(cfg.CheckSource))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.Resume(""); e != nil {
		t.Fatal(e)
	}
	s.testAfterRead = func() {
		if e := os.Link(path, path+".link"); e != nil {
			t.Fatal(e)
		}
	}
	data, _, e := s.Next(context.Background())
	if !errors.Is(e, config.ErrInvalid) || len(data) != 0 || s.off != 0 {
		t.Fatalf("advanced: %v %q %d", e, data, s.off)
	}
}
