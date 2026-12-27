package config

import (
	"context"
	"logagent/internal/record"
	"logagent/internal/sink/file"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditAlias(t *testing.T) {
	d := t.TempDir()
	if err := os.Chmod(d, 0700); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("a", 64)
	sub := filepath.Join(d, "aa")
	if e := os.Mkdir(sub, 0700); e != nil {
		t.Fatal(e)
	}
	out := filepath.Join(sub, id+".json")
	if e := os.WriteFile(out, []byte("{}"), 0600); e != nil {
		t.Fatal(e)
	}
	alias := filepath.Join(d, "app.log")
	if e := os.Link(out, alias); e != nil {
		t.Fatal(e)
	}
	c := Default()
	c.InstanceID = "audit"
	c.StateDir = filepath.Join(d, "state")
	c.Sink.Type = "file"
	c.Sink.Dir = d
	c.Sources = append(c.Sources, SourceConfig{Path: alias})
	fi, _ := os.Stat(alias)
	t.Log("Validate", c.Validate(), "CheckSource", c.CheckSource(alias, fi))
	if c.Validate() == nil || c.CheckSource(alias, fi) == nil {
		t.Error("accepted alias")
	}
}
func TestAuditShardLink(t *testing.T) {
	d := t.TempDir()
	if err := os.Chmod(d, 0700); err != nil {
		t.Fatal(err)
	}
	other := t.TempDir()
	r := record.Record{Stream: "audit", Data: []byte("x"), Length: 1, Width: 2}
	id := r.Key().ID()
	if e := os.Symlink(other, filepath.Join(d, id[:2])); e != nil {
		t.Fatal(e)
	}
	s, e := file.New(d)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close(context.Background())
	e = s.Write(context.Background(), []record.Record{r})
	if e == nil {
		t.Fatal("accepted symlink")
	}
	if _, e := os.Stat(filepath.Join(other, id+".json")); e == nil {
		t.Error("output redirected")
	}
}
