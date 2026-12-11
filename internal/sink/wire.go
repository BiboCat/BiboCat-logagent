package sink

import (
	"time"

	"logagent/internal/record"
)

// WireRecord 是记录写到 sink 时的扁平形式。
//
// 为什么不直接 json.Marshal(record.Record)：Record.Data 的类型是 []byte，
// encoding/json 会把它编码成 base64。落盘产物将无法被 grep、无法被
// Python 校验脚本直接读。这里显式转成字符串。
type WireRecord struct {
	Stream record.StreamID `json:"stream"`
	Epoch  uint64          `json:"epoch"`
	Offset uint64          `json:"offset"`
	Length int             `json:"length"`
	ReadAt time.Time       `json:"read_at"`
	Data   string          `json:"data"`
}

// ToWire 把内部记录转成落盘形式。
func ToWire(r record.Record) WireRecord {
	return WireRecord{
		Stream: r.Stream,
		Epoch:  r.Epoch,
		Offset: r.Offset,
		Length: r.Length,
		ReadAt: r.ReadAt,
		Data:   string(r.Data),
	}
}
