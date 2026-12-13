package recorder

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"logagent/internal/record"
	"logagent/internal/sink"
)

func TestRecorderWritesJSONLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "sink.jsonl")
	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close(context.Background())

	batch := []record.Record{
		{Stream: "s", Length: 1, Width: 3, Data: []byte("a")},
		{Stream: "s", Length: 2, Width: 3, Data: []byte{0xff, 0xfe}},
	}
	if err := s.Write(context.Background(), batch); err != nil {
		t.Fatalf("Write: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	var got []sink.WireRecord
	for sc.Scan() {
		var w sink.WireRecord
		if err := json.Unmarshal(sc.Bytes(), &w); err != nil {
			t.Fatalf("第 %d 行非法 JSON：%v", len(got)+1, err)
		}
		got = append(got, w)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("期望 2 行，实际 %d", len(got))
	}
	if got[0].Width != 3 || got[0].Data != "a" {
		t.Fatalf("第一条错误：%+v", got[0])
	}
	raw, err := base64.StdEncoding.DecodeString(got[1].DataB64)
	if err != nil || string(raw) != string([]byte{0xff, 0xfe}) {
		t.Fatalf("第二条原始字节丢失：%+v err=%v", got[1], err)
	}
}
