package sink

import (
	"encoding/base64"
	"time"
	"unicode/utf8"

	"logagent/internal/record"
)

// WireRecord 是记录写到 sink 时的扁平形式。
//
// 为什么不直接 json.Marshal(record.Record)：Record.Data 的类型是 []byte，
// encoding/json 会把它编码成 base64。落盘产物将无法被 grep、无法被
// Python 校验脚本直接读。这里显式转成字符串。
//
// UTF-8 约定（v0.1.1）：
//   - Data 是合法 UTF-8 时，原样放在 data；
//   - Data 含非法字节时，data 置空，原始字节放进 data_b64。
//
// 这样 encoding/json 不会再把非法字节静默替换成 U+FFFD。消费方看到
// data_b64 存在时应优先使用它；length/width 始终按原始字节计数。
type WireRecord struct {
	Stream  record.StreamID `json:"stream"`
	Epoch   uint64          `json:"epoch"`
	Offset  uint64          `json:"offset"`
	Length  int             `json:"length"`
	Width   int             `json:"width"`
	ReadAt  time.Time       `json:"read_at"`
	Data    string          `json:"data"`
	DataB64 string          `json:"data_b64,omitempty"`
}

// ToWire 把内部记录转成落盘形式。
func ToWire(r record.Record) WireRecord {
	w := WireRecord{
		Stream: r.Stream,
		Epoch:  r.Epoch,
		Offset: r.Offset,
		Length: r.Length,
		Width:  r.Width,
		ReadAt: r.ReadAt,
	}
	if utf8.Valid(r.Data) {
		w.Data = string(r.Data)
	} else {
		w.DataB64 = base64.StdEncoding.EncodeToString(r.Data)
	}
	return w
}
