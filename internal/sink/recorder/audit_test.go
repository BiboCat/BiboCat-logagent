package recorder

import (
	"context"
	"encoding/json"
	"logagent/internal/record"
	"os"
	"testing"
)

func TestAuditTail(t *testing.T) {
	f, e := os.CreateTemp(t.TempDir(), "out")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.WriteString(`{"id":`); e != nil {
		t.Fatal(e)
	}
	s := &Sink{f: f}
	defer f.Close()
	if e = s.Write(context.Background(), []record.Record{{Stream: "a", Data: []byte("x"), Length: 1, Width: 2}}); e != nil {
		t.Fatal(e)
	}
	b, e := os.ReadFile(f.Name())
	if e != nil {
		t.Fatal(e)
	}
	if !json.Valid(b) {
		t.Errorf("success but corrupt JSONL: %s", b)
	}
}
