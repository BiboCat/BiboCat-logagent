package pipeline

import (
	"context"
	"time"
)

// Stats 是最小自监控快照（FR-9 的第一行）。
//
// 指标不是“等有了 metrics endpoint 再做”：没有 lag_bytes 和
// last_ack_at，运维只能看到进程活着，看不到它是不是已经停采了。
type Stats struct {
	BytesRead   uint64
	RecordsRead uint64

	// LagBytes 是“源端已生成、但尚未被 sink 确认”的字节数。
	// 可信时为 >=0；LagKnown=false 时固定为 -1，避免把未知写成 0。
	LagBytes int64
	LagKnown bool

	EpochBumps   uint64
	SendFailures uint64
	// RetryFailures 按进入重试的失败发生次数计，不按记录数计。
	RetryFailures uint64
	// DLQRecords 是成功写入 DLQ 并 fsync 的记录数，按记录数计。
	DLQRecords uint64
	LastAckAt  time.Time

	// SourceRotations / SourceGone 是源侧的累计计数。
	// 没有直接写入 s.stats，而是通过可选接口从源读取：这两个值
	// 发生在 Source 内部，Pipeline 不应该维护第二份真相。
	SourceRotations uint64
	SourceGone      uint64

	// PendingRecords 是包装器当前未闭合记录数（0/1）；
	// PendingBytes 是该未闭合记录已缓冲的原始字节数。
	PendingRecords int
	PendingBytes   int64
}

// lagReporter 是 Source 可选实现的能力：报告“已写入但尚未被 Source
// 读出”的字节数快照。Pipeline 会再加上自己已读出、尚未 ack 的在途批次。
//
// 做成可选接口而不是塞进 source.Source，是因为 journald / WAL 这类
// 未来源的 lag 语义不同，不能强迫所有源实现一个假的数字。
type lagReporter interface {
	LagBytes() (int64, bool)
}

// counterReporter 是 Source 可选实现的能力：报告轮转/路径消失计数。
type counterReporter interface {
	Counters() (rotations, gone uint64)
}

// pendingReporter 是包装器可选实现的能力：报告未闭合多行记录。
// 它和 lag 分开：lag 可能未知，但 pending 字节数仍然可观察。
type pendingReporter interface {
	Pending() (records int, bytes int64)
}

// Snapshot 返回当前计数器的副本。可由 SIGUSR1 或测试随时调用。
func (p *Pipeline) Snapshot() Stats {
	p.mu.Lock()
	st := p.stats
	inflight := p.inFlightBytes
	p.mu.Unlock()

	st.LagBytes = -1
	st.LagKnown = false
	if lr, ok := p.src.(lagReporter); ok {
		if lag, known := lr.LagBytes(); known {
			st.LagBytes = lag + inflight
			st.LagKnown = true
		}
	}
	if cr, ok := p.src.(counterReporter); ok {
		st.SourceRotations, st.SourceGone = cr.Counters()
	}
	if pr, ok := p.src.(pendingReporter); ok {
		st.PendingRecords, st.PendingBytes = pr.Pending()
	}
	return st
}

// LogStats 输出一行结构化心跳/快照。
//
// trigger 取 "timer" 或 "sigusr1"；两者字段完全一致，便于日志检索。
func (p *Pipeline) LogStats(trigger string) {
	st := p.Snapshot()

	lastAck := "never"
	if !st.LastAckAt.IsZero() {
		lastAck = st.LastAckAt.Format(time.RFC3339)
	}

	p.log.Info("heartbeat",
		"trigger", trigger,
		"bytes_read", st.BytesRead,
		"records_read", st.RecordsRead,
		"lag_bytes", st.LagBytes,
		"lag_known", st.LagKnown,
		"pending_records", st.PendingRecords,
		"pending_bytes", st.PendingBytes,
		"epoch_bumps", st.EpochBumps,
		"send_failures", st.SendFailures,
		"retry_failures", st.RetryFailures,
		"dlq_records", st.DLQRecords,
		"last_ack_at", lastAck,
		"source_rotations", st.SourceRotations,
		"source_gone", st.SourceGone,
	)
}

func (p *Pipeline) heartbeatLoop(ctx context.Context) {
	interval := p.heartbeatInterval
	if interval <= 0 {
		interval = time.Minute
	}
	t := time.NewTicker(interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.LogStats("timer")
		}
	}
}

func (p *Pipeline) addBytes(n int) {
	p.mu.Lock()
	p.stats.BytesRead += uint64(n)
	p.mu.Unlock()
}

// addInFlight / clearInFlight 维护“已从 Source 读出、但还没被 sink 确认”
// 的字节数。它不替代 Source 的 lag，而是补齐两者之间的空洞：Source
// 推进了读取位置，但 ack 还没发生。
func (p *Pipeline) addInFlight(n int) {
	p.mu.Lock()
	p.inFlightBytes += int64(n)
	p.mu.Unlock()
}

func (p *Pipeline) clearInFlight(n int) {
	p.mu.Lock()
	p.inFlightBytes -= int64(n)
	if p.inFlightBytes < 0 {
		p.inFlightBytes = 0
	}
	p.mu.Unlock()
}

func (p *Pipeline) addRecords(n int) {
	p.mu.Lock()
	p.stats.RecordsRead += uint64(n)
	p.mu.Unlock()
}

func (p *Pipeline) addEpochBump() {
	p.mu.Lock()
	p.stats.EpochBumps++
	p.mu.Unlock()
}

func (p *Pipeline) addSendFailure() {
	p.mu.Lock()
	p.stats.SendFailures++
	p.mu.Unlock()
}

func (p *Pipeline) addRetryFailure() {
	p.mu.Lock()
	p.stats.RetryFailures++
	p.mu.Unlock()
}

func (p *Pipeline) addDLQRecord() {
	p.mu.Lock()
	p.stats.DLQRecords++
	p.mu.Unlock()
}

func (p *Pipeline) markAck() {
	p.mu.Lock()
	p.stats.LastAckAt = time.Now().UTC()
	p.mu.Unlock()
}
