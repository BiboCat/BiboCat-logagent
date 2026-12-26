// Package record 定义 agent 内部流转的最小数据单元，以及它的幂等键。
//
// 这个包是依赖图的叶子：它不知道 inode、不知道路径、不知道文件格式，
// 也不 import 任何其他内部包。任何想在这里引入"源"或"sink"概念的想法
// 都应该被拒绝——那会让依赖方向倒转。
package record

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
)

// StreamID 标识一条"日志流"——可以理解为"一个有独立读取位置的字节序列"。
//
// 它必须在进程重启、机器重启之后保持不变，否则断点续读就失效了。
// 建议格式：<kind>://<instance_id>@<locator>，例如
//
//	file://7f3a9c@/var/log/app/app.log
//
// 注意：StreamID 必须包含 instance_id，否则两台机器采集同名路径的日志时，
// sink 端会把它们误判为同一条流，去重键会碰撞，导致真实数据被当成重复丢掉。
type StreamID string

// Record 是一条已经从源端切分出来的、边界完整的日志记录。
//
// "边界完整"是硬要求：绝不能产出半条记录。未闭合的半行留在行源，
// 未闭合的多行记录留在 multiline 包装器；只有记录边界确定后才交给
// Pipeline。单行模式的一行就是一条记录。
type Record struct {
	// Stream 是来源流。
	Stream StreamID `json:"stream"`

	// Epoch 在源被轮转、截断、inode 复用等"位置语义失效"的事件上自增。
	// 它让 (Stream, Epoch, Offset, Length) 四元组在时间维度上是唯一的。
	Epoch uint64 `json:"epoch"`

	// Offset 是这条记录在源中的起始字节偏移（相对于该 epoch 的起点）。
	Offset uint64 `json:"offset"`

	// Length 是 Data 的字节数。
	//
	// 单行模式不含该行行尾；多行模式保留内部行尾，只去掉整条记录最后
	// 一行的行尾。注意 Length 不是读取位置的推进量：用 Length 推进会
	// 丢掉最后一行行尾，推进量必须用 Width。
	Length int `json:"length"`

	// Width 是这条记录在源中占用的原始字节数，含所有行尾。
	//
	// 它同时是字节偏移的推进量：记录区间是 [Offset, Offset+Width)。
	// Width-Length 是最后一行的行尾宽度（LF 为 1，CRLF 为 2）；内部行尾
	// 已经包含在 Data 中。消费方据此逐字节还原源文件。
	Width int `json:"width"`

	// Data 是记录内容。
	//
	// 单行模式去掉该行行尾；多行模式保留内部换行和内部 CRLF，只去掉整条
	// 记录最后一行的行尾。允许包含非法 UTF-8 字节：落盘时由
	// sink.WireRecord 用 data_b64 保留原始字节，绝不静默替换成 U+FFFD。
	Data []byte `json:"data"`

	// ReadAt 是 agent 形成这条记录并把它交给 Pipeline 的时刻，不是
	// 第一条日志行的读取时间，也不是业务时间。
	//
	// 追平积压时，ReadAt 会集中在恢复那一刻，因此永远不要把它当业务时间用。
	// 真正的业务时间应该由 sink 侧从 Data 中解析（如果日志里带了）。
	ReadAt time.Time `json:"read_at"`
}

// Key 是去重用的位置派生键。
//
// 为什么不用内容哈希：真实系统里同一条 error 每秒重复上千次是常态。
// 按内容去重会把合法的重复吞掉——那是伪装成去重的数据丢失。
// 位置派生键对"重放"幂等，对"内容重复"无感。
type Key struct {
	Stream StreamID
	Epoch  uint64
	Offset uint64
	Length int
}

// Key 返回该记录的去重键。
func (r Record) Key() Key {
	return Key{
		Stream: r.Stream,
		Epoch:  r.Epoch,
		Offset: r.Offset,
		Length: r.Length,
	}
}

// End 返回这条记录之后的读取位置（即记录区间 [Offset, End)）。
//
// 优先用 Width：它包含 CRLF 的两个分隔字节。Width 为 0 时回退到
// Length，兼容手工构造的历史记录（正常记录源产出的记录 Width > 0）。
func (r Record) End() uint64 {
	width := r.Width
	if width == 0 {
		width = r.Length
	}
	return r.Offset + uint64(width)
}

// ID 返回 Key 的稳定字符串形式，供需要"按 id 写入"的 sink 使用
// （例如 Elasticsearch 的 _id、S3 的对象名、本地文件 sink 的文件名）。
//
// 用 sha256 是为了得到定长、URL 安全、文件系统安全的字符串。
//
// 关键性质（不变量 I5）：同一条记录无论被重算多少次、在哪个进程里算，
// 结果必须完全相同。因此这里绝不能掺入时间、随机数、进程号等任何
// 非确定性成分。
func (k Key) ID() string {
	h := sha256.New()
	// 用 NUL 作为分隔符，避免 ("ab", 1) 与 ("a", 21) 这类拼接歧义。
	fmt.Fprintf(h, "%s\x00%d\x00%d\x00%d", k.Stream, k.Epoch, k.Offset, k.Length)
	return hex.EncodeToString(h.Sum(nil))
}
