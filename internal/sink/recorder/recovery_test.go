package recorder

import (
	"bytes"
	"context"
	"logagent/internal/record"
	"os"
	"path/filepath"
	"testing"
)

func TestRetryShortWrites(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sink.jsonl")
	s, e := New(p)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	defer s.Close(ctx)
	batch := []record.Record{{Stream: "s", Data: []byte{}}, {Stream: "s", Data: []byte{0xff}}}
	calls := 0
	s.write = func(b []byte) (int, error) {
		calls++
		if calls%2 == 1 {
			return s.f.Write(b)
		}
		return s.f.Write(b[:7])
	}
	for i := 0; i < 2; i++ {
		if e = s.Write(ctx, batch); e == nil {
			t.Fatal("short write accepted")
		}
	}
	s.write = nil
	if e = s.Write(ctx, batch); e != nil {
		t.Fatal(e)
	}
	s.Close(ctx)
	b, e := os.ReadFile(p)
	if e != nil || bytes.Count(b, []byte("\n")) != 4 {
		t.Fatal(e, string(b))
	}
	if e = os.WriteFile(p, append(b, '{'), 0600); e != nil {
		t.Fatal(e)
	}
	again, e := New(p)
	if e != nil {
		t.Fatal(e)
	}
	again.Close(ctx)
	got, _ := os.ReadFile(p)
	if !bytes.Equal(got, b) {
		t.Fatal("changed valid records")
	}
	for _, bad := range []string{"", "null", "{}", `{"stream":"a"}`, string(bytes.Replace(bytes.Split(b, []byte("\n"))[0], []byte("\"epoch\":0"), []byte("\"epoch\":null"), 1)), string(bytes.Replace(bytes.Split(b, []byte("\n"))[3], []byte("/w=="), []byte("!!!!"), 1))} {
		data := append(bytes.Clone(b), []byte(bad+"\n")...)
		if e = os.WriteFile(p, data, 0600); e != nil {
			t.Fatal(e)
		}
		if x, e := New(p); e == nil {
			x.Close(ctx)
			t.Fatalf("accepted %q", bad)
		}
		got, _ = os.ReadFile(p)
		if !bytes.Equal(got, data) {
			t.Fatal("changed bad file")
		}
	}

}
