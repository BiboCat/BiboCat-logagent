package logfile

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

func journalPath(stateDir string, stream record.StreamID) string {
	return filepath.Join(stateDir, "handoff", sha256Hex(string(stream))+".json")
}

func TestHandoffRoundTripAndPermissions(t *testing.T) {
	stateDir := t.TempDir()
	stream := record.StreamID("file://inst@/tmp/app.log")
	log := newHandoffLog(stream, stateDir)
	if err := log.load(); err != nil {
		t.Fatalf("load empty: %v", err)
	}
	if len(log.entries) != 0 {
		t.Fatalf("fresh journal entries = %d, want 0", len(log.entries))
	}
	entries := []handoffEntry{
		{Dev: 10, Ino: 20, IDOK: true, Path: "/tmp/app.log", Head: "aa", HeadLen: 1},
		{Dev: 10, Ino: 21, IDOK: true, Path: "/tmp/app.log.1", Head: "bb", HeadLen: 1},
	}
	log.entries = entries
	if err := log.save(); err != nil {
		t.Fatalf("save: %v", err)
	}

	path := journalPath(stateDir, stream)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat journal: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("journal mode = %o, want 0600", fi.Mode().Perm())
	}
	di, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if di.Mode().Perm() != 0o700 {
		t.Fatalf("journal dir mode = %o, want 0700", di.Mode().Perm())
	}

	loaded := newHandoffLog(stream, stateDir)
	if err := loaded.load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded.entries) != 2 || loaded.entries[1].Ino != 21 ||
		loaded.entries[0].Path != "/tmp/app.log" {
		t.Fatalf("round-trip entries = %+v", loaded.entries)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	for _, forbidden := range []string{"offset", "ack", "\"off\""} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("交接日志不应保存 %q：%s", forbidden, raw)
		}
	}
}

func TestHandoffCorruptionFailsClosed(t *testing.T) {
	stream := record.StreamID("file://inst@/tmp/app.log")
	makeLog := func(t *testing.T) (string, string) {
		t.Helper()
		dir := t.TempDir()
		log := newHandoffLog(stream, dir)
		log.entries = []handoffEntry{{Dev: 1, Ino: 2, IDOK: true, Path: "/tmp/app.log"}}
		if err := log.save(); err != nil {
			t.Fatalf("save: %v", err)
		}
		return dir, journalPath(dir, stream)
	}

	cases := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"bad json", func(b []byte) []byte { return b[:len(b)/2] }},
		{"bad crc", func(b []byte) []byte {
			return []byte(strings.Replace(string(b), "/tmp/app.log", "/tmp/other.log", 1))
		}},
		{"bad version", func(b []byte) []byte {
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			m["v"] = 2
			out, _ := json.Marshal(m)
			return out
		}},
		{"stream mismatch", func(b []byte) []byte {
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			m["stream"] = "file://inst@/tmp/other.log"
			out, _ := json.Marshal(m)
			return out
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, path := makeLog(t)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if err := os.WriteFile(path, tc.mutate(raw), 0o600); err != nil {
				t.Fatalf("write: %v", err)
			}
			log := newHandoffLog(stream, dir)
			if err := log.load(); err == nil {
				t.Fatalf("corrupt journal should fail, got entries=%+v", log.entries)
			}
		})
	}
}

func TestHandoffEntryLimit(t *testing.T) {
	log := newHandoffLog("file://inst@/tmp/app.log", "")
	log.entries = make([]handoffEntry, maxHandoffEntries)
	err := log.appendEntry(handoffEntry{Ino: 1})
	if !errors.Is(err, errHandoffEntryLimit) {
		t.Fatalf("append beyond limit err = %v, want entry limit", err)
	}
}

func TestHandoffSourceReadsCorruptJournalAsHandoffLost(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")
	s, err := New("inst", path, time.Millisecond, 1024, 1<<20, WithStateDir(stateDir))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	journal := journalPath(stateDir, s.ID())
	if err := os.WriteFile(journal, []byte("{torn"), 0o600); err != nil {
		t.Fatalf("write corrupt journal: %v", err)
	}
	_ = s.Close()

	s2, err := New("inst", path, time.Millisecond, 1024, 1<<20, WithStateDir(stateDir))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(""); !errors.Is(err, source.ErrHandoffLost) {
		t.Fatalf("Resume with corrupt journal err = %v, want ErrHandoffLost", err)
	}
}
