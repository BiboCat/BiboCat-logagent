// Package pipeline 是唯一的编排者：把 源 → 切分 → 投递 → 确认 串起来。
//
// 整个崩溃一致性的秘密就在 Run 里那一小段：
//
//	read → frame → sink.Write → state.Acknowledge
//
// 顺序绝不能变。把 Acknowledge 提到 Write 之前，就是丢数据（不变量 I1）。
// 这也是为什么 State 包刻意不提供 SetCursor 之类的方法——只要
// "推进进度"和"sink 已确认"不共享同一个调用点，就迟早会有人写错。
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"logagent/internal/frame"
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
	src source.Source
	snk sink.Sink
	st  *state.Tracker
	log *slog.Logger

	mu                  sync.Mutex
	stats               Stats
	inFlightBytes       int64
	heartbeatInterval   time.Duration
	resumeRetryInterval time.Duration

	// 测试钩子：生产路径永远为 nil。
	testAfterStartEpoch func()
	testAfterResetTo    func()
	testAfterAck        func()
}

// New 创建 Pipeline。
func New(src source.Source, snk sink.Sink, st *state.Tracker, log *slog.Logger) *Pipeline {
	return &Pipeline{
		src:                 src,
		snk:                 snk,
		st:                  st,
		log:                 log,
		heartbeatInterval:   time.Minute,
		resumeRetryInterval: defaultResumeRetryInterval,
	}
}

// SinkWriteError 把 sink 失败的分类带到 main，用于退出码映射。
//
// 为什么不在 pipeline 里直接 os.Exit：pipeline 是库，退出策略属于
// main；否则单元测试无法观察“永久失败”和“暂时失败”的区别。
type SinkWriteError struct {
	Failure sink.Failure
	Hint    time.Duration
	Err     error
}

func (e *SinkWriteError) Error() string {
	if e.Failure == sink.Permanent {
		return fmt.Sprintf("pipeline: permanent sink failure (DLQ not implemented yet): %v", e.Err)
	}
	return fmt.Sprintf("pipeline: sink write failed (failure=%v hint=%v): %v",
		e.Failure, e.Hint, e.Err)
}

func (e *SinkWriteError) Unwrap() error { return e.Err }

// Run 持续采集直到 ctx 取消或遇到终止性错误。
//
// 启动时与运行中的分支选择对应 docs/architecture.md §5 的 R1–R10。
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

	fr := &frame.Line{}

	for {
		if ctx.Err() != nil {
			return nil
		}

		data, next, err := p.src.Next(ctx)
		if err == nil && len(data) > 0 {
			p.addBytes(len(data))
			// 从 Next 返回起，这批数据就已经离开源端、但还没有被
			// sink 确认；在 ack 成功之前它必须继续计入 lag。
			p.addInFlight(len(data))
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			switch {
			case errors.Is(err, source.ErrReset), errors.Is(err, source.ErrTruncated):
				// 运行中发生轮转/截断。Source 已经确保旧 fd 被读到
				// 连续 drain 窗口没有新字节，才返回这个错误。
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
				// 旧文件里未闭合的半条记录必须丢弃：它属于旧 epoch。
				fr = &frame.Line{}
				continue

			case errors.Is(err, source.ErrSourceGone):
				p.log.Warn("source is gone mid-stream", "stream", stream)
				return fmt.Errorf("pipeline: source is gone: %w", err)

			case errors.Is(err, source.ErrLineTooLong):
				// 单条记录超过 max_line_bytes。故意停下来报清楚原因，
				// 而不是静默截断——截断会产出内容错误的记录，
				// 还占一个正常的位置键，事后极难发现。
				return fmt.Errorf(
					"pipeline: %s: %w (raise max_line_bytes in config, "+
						"or this file is not a text log)", stream, err)

			default:
				return fmt.Errorf("pipeline: read %s: %w", stream, err)
			}
		}

		frames := fr.Feed(data)
		p.addRecords(len(frames))
		if len(frames) == 0 {
			// 只拿到半条记录（结尾没有换行）。
			//
			// 这里既不能产出记录，也不能推进位置：那半条记录的字节
			// 还没有对应的完整记录，下一次读会把它们补齐。
			// 如果在这里推进位置，重启后会从半条记录的中间开始读，
			// 产出一条被截断的垃圾记录。
			continue
		}

		batch := make([]record.Record, 0, len(frames))
		off := offset
		now := time.Now().UTC()
		for _, f := range frames {
			batch = append(batch, record.Record{
				Stream: stream,
				Epoch:  epoch,
				Offset: off,
				Length: len(f.Data),
				Width:  f.Width,
				Data:   f.Data,
				ReadAt: now,
			})
			// 用 Width（含分隔符）而不是 Length+1：
			// 遇到 CRLF 时后者会产生 1 字节漂移，破坏不变量 I4。
			off += uint64(f.Width)
		}

		// 【顺序不能变】先投递，成功了才推进位置（不变量 I1）。
		if err := p.snk.Write(ctx, batch); err != nil {
			p.addSendFailure()
			return p.writeFailure(err)
		}

		if err := p.st.Acknowledge(ctx, state.Batch{
			Stream:  stream,
			Epoch:   epoch,
			From:    from,
			To:      next,
			Offset:  off,
			Records: batch,
		}); err != nil {
			return fmt.Errorf("pipeline: acknowledge %s: %w", stream, err)
		}
		p.clearInFlight(len(data))
		p.markAck()
		if p.testAfterAck != nil {
			p.testAfterAck()
		}

		from = next
		offset = off
	}
}

// writeFailure 处理投递失败。
//
// TODO(v1)：两条都是骨架里的占位实现，但语义已经定好：
//
//   - Permanent（毒记录）→ 写死信队列 + 跳过 + 水位越过它。
//     不实现 DLQ 的后果是：一条被 sink 按 schema 拒绝的记录会【永久】
//     堵死这条流，因为不变量 I3 禁止跳过任何批次。
//
//   - Retryable / Backoff → 进程内按 hint 或指数退避重试，
//     而不是靠 systemd 重启整个进程。
//
// 在实现之前，这里直接返回错误让上层退出并由 systemd 重启。
// 这会让该流阻塞，但不会丢数据（I1 未被违反）——宁可停住，不可丢。
func (p *Pipeline) writeFailure(err error) error {
	failure, hint := sink.Classify(err)
	return &SinkWriteError{Failure: failure, Hint: hint, Err: err}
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
