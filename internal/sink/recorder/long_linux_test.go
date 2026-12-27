package recorder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"logagent/internal/record"
	"logagent/internal/sink"
	"os"
	"path/filepath"
	"testing"
)

func TestLargeRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history")
	for _, data := range [][]byte{bytes.Repeat([]byte("中🚀\n\"<"), 100000), bytes.Repeat([]byte{255, 0}, 500000)} {
		b, e := json.Marshal(sink.ToWire(record.Record{Data: data}))
		if e != nil {
			t.Fatal(e)
		}
		b = append(b, '\n')
		if e = os.WriteFile(path, b, 0600); e != nil {
			t.Fatal(e)
		}
		if _, e = Inspect(path); e != nil {
			t.Fatal(e)
		}
		if data[0] == 255 {
			b[len(b)-5] = '!'
		} else {
			b[len(b)-5] = 1
		}
		if e = os.WriteFile(path, b, 0600); e != nil {
			t.Fatal(e)
		}
		if _, e = Inspect(path); e == nil {
			t.Fatal("accepted corrupt record")
		}
	}
}
func TestRepairCorruptionStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sink.jsonl")
	s, e := New(path)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	defer s.Close(ctx)
	if _, e = s.f.WriteString("{}\n"); e != nil {
		t.Fatal(e)
	}
	s.ready = false
	if e = s.Write(ctx, []record.Record{{Stream: "s"}}); !errors.Is(e, sink.ErrUnsafeOutput) {
		t.Fatalf("retry would hide corruption: %v", e)
	}
	b, e := os.ReadFile(path)
	if e != nil || string(b) != "{}\n" {
		t.Fatal("changed corrupt file")
	}
}
