// Package source 定义"日志来源"的窄接口。
//
// 设计约束（非常重要）：核心只认识 Cursor 这个不透明字符串，绝不认识
// inode / offset / 路径。这样做的好处是：以后新增 journald（它的位置标记
// 就是 cursor）、容器 CRI 日志、以及"网络 push 先落 WAL、再把 WAL 当源"
// 这三种形态时，内核与状态文件格式都不需要改动。
//
// 代价只是现在多写了一层间接——几乎为零。
package source

import (
	"context"
	"errors"
	"fmt"

	"logagent/internal/record"
)

// Cursor 是"读到哪儿了"的不透明标记。由具体 Source 解释，核心不解析。
//
// 用 string 而不是 []byte 的原因：可比较（能直接当 map key）、
// 能直接序列化进 JSON（状态文件）。
type Cursor string

// PositionKey 是行/记录结束位置的稳定边界键。
//
// 它和 Cursor 的区别是：Cursor 用于 Resume 和 state.log，包含可能随文件
// 增长而变化的诊断信息（例如 logfile 的前缀指纹）；PositionKey 只用于
// 判断“重放时是不是同一个行尾”，因此不能包含随文件增长变化的字段。
// 对日志文件源，稳定键是 (dev, ino, 行结束 offset)。
//
// 空字符串表示源无法提供稳定身份；多行模式必须失败关闭，不能拿不稳定的
// 值去匹配边界。
type PositionKey string

// LineTooLongError 是行级源报告超长物理行时的结构化错误。
//
// Offset 是该物理行的起始数值 offset；Limit 是配置上限。包装器据此补上
// stream 与记录起始 offset，不解析 cursor 字符串。
type LineTooLongError struct {
	Offset uint64
	Limit  int
	Window int
}

func (e *LineTooLongError) Error() string {
	return fmt.Sprintf(
		"%s: no newline within %d bytes at offset %d "+
			"(raise max_line_bytes, or the file is not a text log)",
		ErrLineTooLong, e.Window, e.Offset)
}

// Unwrap 让 errors.Is(err, ErrLineTooLong) 成立。
func (e *LineTooLongError) Unwrap() error { return ErrLineTooLong }

var (
	// ErrSourceGone 表示“启动时源就不存在”。
	//
	// 运行中路径消失由 logfile 自己保留旧 fd 并等待路径重现，不返回这个
	// 错误。上层看到它时按退出码 3 交给 systemd 退避重启。
	ErrSourceGone = errors.New("source: gone")

	// ErrTruncated 表示源变短了（典型的 copytruncate 轮转）。
	// 上层应 epoch++ 并从 0 重读。
	ErrTruncated = errors.New("source: truncated")

	// ErrReset 表示位置语义失效（inode 被复用、文件头指纹不匹配、
	// rename 轮转且旧 fd 已排空、同 inode 就地改写）。
	// 上层应 epoch++ 并从 0 重读。
	ErrReset = errors.New("source: position reset")

	// ErrLineTooLong 表示单条记录超过了配置的上限。
	//
	// 故意做成错误而不是"静默截断"：静默截断会产出内容错误的记录，
	// 而且它会占一个正常的位置键，事后极难发现。
	// 让 agent 停下来并报清楚原因，符合"宁可停住，不可丢"的取值。
	ErrLineTooLong = errors.New("source: record exceeds max_line_bytes")

	// ErrHandoffLost 表示交接日志损坏，或 state cursor / 交接日志要求的
	// 待读文件无法定位/校验。
	//
	// 这是永久错误：上层不得据此跳过当前文件去读后面的文件，也不能
	// 忽略交接日志重建列表。宁可停下，不可跳过尚未确认的数据。
	ErrHandoffLost = errors.New("source: handoff state lost")
)

// EpochStarter 是 Source 的可选能力：位置语义失效后，由源自己确定
// 新 epoch 的起点，并返回该起点的 cursor。
//
// 设计成独立接口而不是扩大 Source：还没解决“起点是什么”的源可以继续
// 走旧的 Reset + Resume("") 路径；文件源必须实现它，以保证
// state.log 中的新 epoch cursor 指向确定的新文件，而不是空串。
type EpochStarter interface {
	// StartEpoch 在 Next 或 Resume 返回 ErrReset / ErrTruncated 后被调用。
	// 它把源定位到新 epoch 的起点并返回该起点的 cursor；返回的 cursor
	// 必须非空。调用方在它之后必须先把 cursor 通过 state.ResetTo 落盘，
	// 才能把这个 epoch 的数据交给 sink。
	StartEpoch(ctx context.Context) (Cursor, error)
}

// Line 是一条完整的物理行（包含行尾），以及它结束后的位置。
//
// Data 归调用方所有；End 是“读取该行之后的位置”，不是下一条记录的
// 位置。Offset 是该行起始位置的数值偏移，仅用于错误信息与记账，Pipeline
// 不解析它。EndKey 是稳定的边界键，用于超时边界的重放匹配。
type Line struct {
	Data   []byte
	Width  int
	Offset uint64
	End    Cursor
	EndKey PositionKey
}

// LineSource 是原始行级接口：一次返回一批完整物理行，不认识多行规则、
// 超时、sink 或 DLQ。没有换行符的半行永远不返回。
//
// NextLines 在成功返回前不得推进位置，成功返回时一次性提交本批位置。
// 返回前检查 ctx：ctx 已取消/超时时不得返回任何行或推进位置。它不得
// 返回空成功批次，也不得在同一次返回里给出旧行和 ErrReset/ErrTruncated
// （先返回可交付的旧行，下一次调用再返回错误）。
type LineSource interface {
	ID() record.StreamID
	Resume(cursor Cursor) error
	NextLines(ctx context.Context) ([]Line, error)
	Close() error
}

// RecordEntry 是包装器交给 Pipeline 的一条完整记录。
//
// 包装器只负责记录边界、Data/Width 和结束位置；Stream/Epoch/Offset/
// Length/ReadAt 由 Pipeline 根据自己的持久 offset 和当前 epoch 填充。
// End 指向该完整记录之后；Data 中的换行不代表记录边界。
type RecordEntry struct {
	Data   []byte
	Width  int
	End    Cursor
	EndKey PositionKey
}

// RecordSource 是记录批次接口：一次返回一批完整记录，每批非空。
// 最后的 End 是该批可确认的位置；未闭合记录不得出现在批次中。
type RecordSource interface {
	ID() record.StreamID
	Resume(cursor Cursor) error
	NextRecords(ctx context.Context) ([]RecordEntry, error)
	Close() error
}

// Source 是 v0.2.1 及以前的原始源接口，保留给既有源端测试、库调用方和
// logfile 的兼容适配。v0.2.2 的 Pipeline 消费 RecordSource；行级源使用
// LineSource，多行包装器输出记录批次。
//
// 一条硬性要求：同一个 Cursor 重放，必须得到同样的字节序列。
//
// 不满足这个要求的东西（网络 push socket、未开持久化的 journald 转发）
// 不能直接实现本接口。正确做法是先把它落成本地 WAL 文件，再把 WAL
// 当作 Source——这样"不可重放"被转化成了"可重放"，内核一行不改。
type Source interface {
	// ID 必须跨进程重启、跨机器重启保持稳定。
	// 它必须包含 instance_id，避免多机同名路径在 sink 端被误判为同一条流。
	ID() record.StreamID

	// Resume 定位到 cursor。cursor 为空字符串表示从头开始。
	//
	// 若源当前状态让该 cursor 失去意义（文件被换掉、变短了），
	// 返回 ErrReset 或 ErrTruncated，由上层决定是否 epoch++ 并从 0 重读。
	// Resume 只做定位，不返回数据。
	Resume(cursor Cursor) error

	// Next 阻塞直到有数据、ctx 取消、或源消失。
	//
	// 返回值语义（这是整个设计的枢纽，改了就会丢数据）：
	//
	//   - data 是本次读到的字节，且【必须落在记录边界上】。对按行切分的
	//     源来说，它的最后一个字节必须是分隔符；不完整的尾部由 Source
	//     自己留在缓冲里（或者退回文件），下一次再返回。
	//
	//     这条约束是硬要求。如果 Source 只推进到"读了多少字节"而不顾
	//     记录边界，那么持久化的位置就会落在记录中间，重启后从半条记录
	//     的中间开始读——那半条的前半段永久丢失。
	//
	//   - data 归调用方所有：Source 保证返回之后不再改写这个切片。
	//     （否则跨 goroutine 传递会读到被覆盖的内存，这是 Go 里最经典的
	//     slice 别名 bug。）
	//
	//   - next 是"假如这批数据被 sink 确认，应当持久化的位置"。
	//     它此刻还没有成为事实。只有经过 state.Tracker.Acknowledge
	//     之后，它才会写进磁盘。绝不可以在 Next 之后自行持久化它。
	Next(ctx context.Context) (data []byte, next Cursor, err error)

	// Close 释放资源（文件描述符、inotify watch 等）。
	Close() error
}

// StartBinder enriches a zero-offset cursor using the first emitted record.
type StartBinder interface {
	BindStart(from, end Cursor) (Cursor, error)
}
