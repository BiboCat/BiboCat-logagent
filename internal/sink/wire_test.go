package sink

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"logagent/internal/record"
)

func TestToWireCarriesWidth(t *testing.T) {
	// "a\r\n"：Data 只有 1 字节，Width 必须是 3。
	w := ToWire(record.Record{Length: 1, Width: 3, Data: []byte("a")})
	if w.Width != 3 || w.Length != 1 || w.Data != "a" {
		t.Fatalf("wire 字段错误：%+v", w)
	}
}

func TestToWireInvalidUTF8UsesBase64(t *testing.T) {
	raw := []byte{0xff, 'x', 0xfe}
	w := ToWire(record.Record{Length: len(raw), Width: len(raw) + 1, Data: raw})

	if w.Data != "" {
		t.Fatalf("非法 UTF-8 不应塞进 data，实际 %q", w.Data)
	}
	if w.DataB64 != base64.StdEncoding.EncodeToString(raw) {
		t.Fatalf("data_b64 = %q，期望 %q", w.DataB64, base64.StdEncoding.EncodeToString(raw))
	}

	b, err := json.Marshal(w)
	if err != nil {
		t.Fatalf("JSON 序列化失败：%v", err)
	}
	if strings.ContainsRune(string(b), '\uFFFD') {
		t.Fatalf("JSON 产物里出现了 U+FFFD：%s", b)
	}

	var got WireRecord
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("反序列化失败：%v", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(got.DataB64)
	if err != nil {
		t.Fatalf("解析 data_b64 失败：%v", err)
	}
	if string(decoded) != string(raw) {
		t.Fatalf("原始字节丢失：got=%v want=%v", decoded, raw)
	}
	if utf8.ValidString(got.Data) == false {
		t.Fatalf("data 字段必须是合法 UTF-8：%q", got.Data)
	}
}

func TestToWireEmptyLineStillHasDataField(t *testing.T) {
	b, err := json.Marshal(ToWire(record.Record{Width: 1, Data: nil}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(b), `"data":""`) {
		t.Fatalf("空行应保留 data 字段：%s", b)
	}
}
