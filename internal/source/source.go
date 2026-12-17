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

	"logagent/internal/record"
)

// Cursor 是"读到哪儿了"的不透明标记。由具体 Source 解释，核心不解析。
//
// 用 string 而不是 []byte 的原因：可比较（能直接当 map key）、
// 能直接序列化进 JSON（状态文件）。
type Cursor string

var (
	// ErrSourceGone 表示“启动时源就不存在”。
	//
	// v0.1.1 起，运行中路径消失由 logfile 自己保留旧 fd 并等待路径重现，
	// 不再返回这个错误。上层看到它时按退出码 3 交给 systemd 退避重启。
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

// Source 是可重放的日志来源。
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
