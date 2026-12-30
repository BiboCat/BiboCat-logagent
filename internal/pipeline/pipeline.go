// Package pipeline 是唯一的编排者：把 源（记录批次） → 投递 → 确认 串起来。
//
// 整个崩溃一致性的秘密就在 Run 里那一小段：
//
//	read records → deliver（重试 / 逐条隔离 / DLQ）→ state.Acknowledge
//
// 顺序绝不能变。把 Acknowledge 提到记录有归宿（sink 成功或永久失败已
// fsync 进 DLQ）之前，就是丢数据（不变量 I1）。这也是为什么 State 包
// 刻意不提供 SetCursor 之类的方法——只要"推进进度"和"记录已有归宿"
// 不共享同一个调用点，就迟早会有人写错。
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source"
	"logagent/internal/state"
)

// resumeRetryInterval 是“轮转后目标文件还没出现”时的重试间隔。
// Source 自身会等待路径消失；这里只处理检测到轮转后、Resume 那一瞬间
// 新文件还没创建出来的竞态。
const defaultResumeRetryInterval = 200 * time.Millisecond

// Pipeline 编排一个流的采集。
type Pipeline struct {
	src source.RecordSource
	snk sink.Sink
	st  *state.Tracker
	log *slog.Logger
	dlq DLQWriter

	mu                  sync.Mutex
	stats               Stats
	inFlightBytes       int64
	heartbeatInterval   time.Duration
	resumeRetryInterval time.Duration

	// retryWait 等待 Retryable/Backoff 的重试间隔。默认是响应 context 的
	// timer；同包测试可以替换它来模拟时间，生产不暴露配置开关。
	retryWait func(context.Context, time.Duration) error

	// 测试钩子：生产路径永远为 nil。
	testAfterStartEpoch func()
	testAfterResetTo    func()
	testAfterAck        func()
	testAfterSinkWrite  func()
	testAfterDLQWrite   func()
}

// New 创建 Pipeline。src 是记录批次源：单行和多行都经包装器走同一条路径。
func New(src source.RecordSource, snk sink.Sink, st *state.Tracker, log *slog.Logger) *Pipeline {
	return &Pipeline{
		src:                 src,
		snk:                 snk,
		st:                  st,
		log:                 log,
		heartbeatInterval:   time.Minute,
		resumeRetryInterval: defaultResumeRetryInterval,
		retryWait:           defaultRetryWait,
	}
}

// SetDLQWriter 注入 DLQ 写入器。必须在 Run 之前调用；生产由 main 注入，
// 测试可以注入失败/阻塞的假实现。没有注入时遇到永久失败会失败关闭，
// 不会跳过记录。
func (p *Pipeline) SetDLQWriter(w DLQWriter) { p.dlq = w }

// SinkWriteError 保留给 main 的退出码映射兼容。
//
// v0.2.1 起 Run 不再因 Retryable/Backoff 返回它（sink 暂时失败在进程内
// 重试），永久失败则先写 DLQ；退出码 2 保留为语义位，当前不再产生。
// 为什么不在 pipeline 里直接 os.Exit：pipeline 是库，退出策略属于
// main；否则单元测试无法观察不同失败路径的区别。
type SinkWriteError struct {
	Failure sink.Failure
	Hint    time.Duration
	Err     error
}

func (e *SinkWriteError) Error() string {
	return fmt.Sprintf("pipeline: sink write failed (failure=%v hint=%v): %v",
		e.Failure, e.Hint, e.Err)
}

func (e *SinkWriteError) Unwrap() error { return e.Err }

// Run 持续采集直到 ctx 取消或遇到终止性错误。
//
// 启动时与运行中的分支选择对应 docs/architecture.md §8 的 R1–R14。
func (p *Pipeline) Run(ctx context.Context) error {
	stream := p.src.ID()

	hbCtx, hbCancel := context.WithCancel(ctx)
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		p.heartbeatLoop(hbCtx)
	}()
	// Run 返回之前必须等 heartbeat 退出：否则 main 随后关闭 source 时，
	// heartbeat 的 Snapshot 还可能去访问已经被 Close 的源。
	defer func() {
		hbCancel()
		hbWG.Wait()
	}()

	// R1：没有持久化记录就是从未开始过。
	pos, ok := p.st.Position(stream)
	from := source.Cursor("")
	if ok {
		from = pos.Cursor
	}

	if err := p.src.Resume(from); err != nil {
		switch {
		case errors.Is(err, source.ErrReset), errors.Is(err, source.ErrTruncated):
			// R4/R5/R6：位置语义失效（inode 复用 / 截断 / 被替换）。
			// 文件源通过 StartEpoch 明确给出新 epoch 的起始 cursor，
			// 再把它持久化；不能再用 Reset + Resume("") 的空 cursor。
			p.log.Warn("source position is no longer valid; starting a new epoch",
				"stream", stream, "reason", err)
			if rerr := p.startNewEpoch(ctx, stream, err.Error()); rerr != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("pipeline: start new epoch: %w", rerr)
			}

		case errors.Is(err, source.ErrSourceGone):
			// R3：启动时源不存在。交给 main 映射退出码 3，
			// 由 systemd 按 StartLimitBurst 退避重启；运行中路径消失
			// 由 Source 自己等待，不会走到这里。
			p.log.Warn("source is gone at startup", "stream", stream)
			return fmt.Errorf("pipeline: source is gone: %w", err)

		default:
			return fmt.Errorf("pipeline: resume %s: %w", stream, err)
		}

		// 关键：新 epoch 落盘之后必须重新取进度，否则 from 仍是旧游标，
		// 下一次 Acknowledge 会因为 From 对不上而返回 ErrGap。
		pos, _ = p.st.Position(stream)
		from = pos.Cursor
	}

	epoch := pos.Epoch
	offset := pos.Offset

	for {
		if ctx.Err() != nil {
			return nil
		}

		entries, err := p.src.NextRecords(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			switch {
			case errors.Is(err, source.ErrReset), errors.Is(err, source.ErrTruncated):
				// 运行中发生轮转/截断。包装器已经把旧 epoch 已形成的
				// 完整记录交给 Pipeline 并确认；这里只需切到新 epoch。
				// 文件源通过 StartEpoch 明确给出新文件起点；先把新
				// cursor 落盘，再读取，避免重启后按当前 path 跳过 B。
				p.log.Warn("source rotated or truncated mid-stream; starting a new epoch",
					"stream", stream, "epoch", epoch, "reason", err)
				if rerr := p.startNewEpoch(ctx, stream, err.Error()); rerr != nil {
					if ctx.Err() != nil {
						return nil
					}
					return fmt.Errorf("pipeline: start new epoch: %w", rerr)
				}
				pos, _ = p.st.Position(stream)
				epoch = pos.Epoch
				offset = pos.Offset
				from = pos.Cursor
				continue

			case errors.Is(err, source.ErrSourceGone):
				p.log.Warn("source is gone mid-stream", "stream", stream)
				return fmt.Errorf("pipeline: source is gone: %w", err)

			case errors.Is(err, source.ErrLineTooLong):
				// 记录超过 max_line_bytes。故意停下来报清楚原因，
				// 而不是静默截断——截断会产出内容错误的记录，
				// 还占一个正常的位置键，事后极难发现。
				return fmt.Errorf(
					"pipeline: %s: %w (raise max_line_bytes in config, "+
						"or this file is not a text log)", stream, err)

			default:
				return fmt.Errorf("pipeline: read %s: %w", stream, err)
			}
		}
		if len(entries) == 0 {
			return fmt.Errorf("pipeline: %s: source returned an empty record batch", stream)
		}

		batch := make([]record.Record, 0, len(entries))
		off := offset
		var width int
		now := time.Now().UTC()
		for _, entry := range entries {
			if entry.Width <= 0 || entry.End == "" {
				return fmt.Errorf(
					"pipeline: %s: invalid record batch entry (width=%d, end=%q)",
					stream, entry.Width, entry.End)
			}
			batch = append(batch, record.Record{
				Stream: stream,
				Epoch:  epoch,
				Offset: off,
				Length: len(entry.Data),
				Width:  entry.Width,
				Data:   entry.Data,
				ReadAt: now,
			})
			// 用 Width（含行尾）而不是 Length+1：遇到 CRLF/多行时，
			// 后者会产生偏移漂移，破坏不变量 I4。
			off += uint64(entry.Width)
			width += entry.Width
		}
		next := entries[len(entries)-1].End

		if binder, ok := p.src.(source.StartBinder); ok && offset == 0 {
			bound, err := binder.BindStart(from, entries[0].End)
			if err != nil {
				return fmt.Errorf("pipeline: bind start: %w", err)
			}
			if bound != from {
				if err := p.st.BindStart(stream, epoch, from, bound); err != nil {
					return err
				}
				from = bound
			}
		}
		p.addRecords(len(batch))
		p.addBytes(width)
		// 从 NextRecords 返回起，这批记录就已经离开包装器、但还没有被
		// sink 确认；在 ack 成功之前它必须继续计入 lag。
		p.addInFlight(width)

		// 【顺序不能变】整批记录都有归宿（sink 成功或永久失败已持久化进
		// DLQ）之后，才推进位置（不变量 I1）。重试、逐条隔离与 DLQ 的
		// 细节在 deliverBatch 里，确认只发生一次。
		ack := state.Batch{
			Stream:  stream,
			Epoch:   epoch,
			From:    from,
			To:      next,
			Offset:  off,
			Records: batch,
		}
		if err := p.deliverBatch(ctx, batch, ack); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		p.clearInFlight(width)
		p.markAck()
		if p.testAfterAck != nil {
			p.testAfterAck()
		}

		from = next
		offset = off
	}
}

// startNewEpoch 把源切到新 epoch，并先持久化新 epoch 的起始 cursor。
//
// 实现了 source.EpochStarter 的源由源自己确定起点（文件源还要确保持久化
// 交接日志）；未实现的源保留旧的 Reset + Resume("") 路径。无论哪条路径，
// 都在读取新 epoch 数据之前完成 state 落盘。
func (p *Pipeline) startNewEpoch(ctx context.Context, stream record.StreamID, reason string) error {
	if es, ok := p.src.(source.EpochStarter); ok {
		for {
			cur, err := es.StartEpoch(ctx)
			if err == nil {
				if cur == "" {
					return errors.New("pipeline: source returned empty epoch-start cursor")
				}
				if p.testAfterStartEpoch != nil {
					p.testAfterStartEpoch()
				}
				if rerr := p.st.ResetTo(ctx, stream, cur, 0, reason); rerr != nil {
					return fmt.Errorf("pipeline: reset state: %w", rerr)
				}
				if p.testAfterResetTo != nil {
					p.testAfterResetTo()
				}
				p.addEpochBump()
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, source.ErrSourceGone) {
				// 轮转瞬间新文件还没出现：等路径回来再让源确定起点。
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(p.resumeRetryInterval):
				}
				continue
			}
			return err
		}
	}
	if err := p.st.Reset(ctx, stream, reason); err != nil {
		return fmt.Errorf("pipeline: reset state: %w", err)
	}
	p.addEpochBump()
	if err := p.resumeWithWait(ctx, ""); err != nil {
		return err
	}
	return nil
}

// resumeWithWait 在轮转后的短暂窗口里等待目标路径重新出现。
//
// 只在“刚刚确认过轮转/位置失效”之后调用。启动时源不存在不应该无限等：
// 那种情况由 main 退出码 3 交给 systemd 退避重启。
func (p *Pipeline) resumeWithWait(ctx context.Context, cursor source.Cursor) error {
	for {
		err := p.src.Resume(cursor)
		if err == nil {
			return nil
		}
		if !errors.Is(err, source.ErrSourceGone) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.resumeRetryInterval):
		}
	}
}
