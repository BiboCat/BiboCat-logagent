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
	"time"

	"logagent/internal/frame"
	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source"
	"logagent/internal/state"
)

// Pipeline 编排一个流的采集。
type Pipeline struct {
	src source.Source
	snk sink.Sink
	st  *state.Tracker
	log *slog.Logger
}

// New 创建 Pipeline。
func New(src source.Source, snk sink.Sink, st *state.Tracker, log *slog.Logger) *Pipeline {
	return &Pipeline{src: src, snk: snk, st: st, log: log}
}

// Run 持续采集直到 ctx 取消或遇到终止性错误。
//
// 启动时与运行中的分支选择对应 docs/architecture.md §5 的 R1–R10。
func (p *Pipeline) Run(ctx context.Context) error {
	stream := p.src.ID()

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
			// 自增 epoch 并从 0 重读：旧数据不丢，但绝不能拿旧 offset
			// 去读一个新文件——那会跳过一大段真实日志。
			p.log.Warn("source position is no longer valid; starting a new epoch",
				"stream", stream, "reason", err)
			if rerr := p.st.Reset(ctx, stream, err.Error()); rerr != nil {
				return fmt.Errorf("pipeline: reset state: %w", rerr)
			}
			if rerr := p.src.Resume(""); rerr != nil {
				return fmt.Errorf("pipeline: resume from scratch: %w", rerr)
			}

		case errors.Is(err, source.ErrSourceGone):
			// R3：源不存在。标记后结束这个流，不阻塞其他流。
			p.log.Warn("source is gone", "stream", stream)
			return nil

		default:
			return fmt.Errorf("pipeline: resume %s: %w", stream, err)
		}

		// 关键：Reset 之后必须重新取进度，否则 from 仍是旧游标，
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
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			switch {
			case errors.Is(err, source.ErrReset), errors.Is(err, source.ErrTruncated):
				// 运行中发生轮转/截断。注意：logfile 只在旧句柄读到 EOF
				// 之后才做这个判定，所以旧文件已经排空，不会丢数据。
				// （但它仍可能被写入方继续写入——那种"排空旧 inode"的
				// 场景是 v1 的缺口，见 README「当前状态」。）
				p.log.Warn("source rotated or truncated mid-stream; starting a new epoch",
					"stream", stream, "epoch", epoch, "reason", err)
				if rerr := p.st.Reset(ctx, stream, err.Error()); rerr != nil {
					return fmt.Errorf("pipeline: reset state: %w", rerr)
				}
				if rerr := p.src.Resume(""); rerr != nil {
					return fmt.Errorf("pipeline: resume after rotation: %w", rerr)
				}
				pos, _ = p.st.Position(stream)
				epoch = pos.Epoch
				offset = pos.Offset
				from = pos.Cursor
				// 旧文件里未闭合的半条记录必须丢弃：它属于旧 epoch。
				fr = &frame.Line{}
				continue

			case errors.Is(err, source.ErrSourceGone):
				p.log.Warn("source is gone", "stream", stream)
				return nil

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
				Data:   f.Data,
				ReadAt: now,
			})
			// 用 Width（含分隔符）而不是 Length+1：
			// 遇到 CRLF 时后者会产生 1 字节漂移，破坏不变量 I4。
			off += uint64(f.Width)
		}

		// 【顺序不能变】先投递，成功了才推进位置（不变量 I1）。
		if err := p.snk.Write(ctx, batch); err != nil {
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

	if failure == sink.Permanent {
		return fmt.Errorf("pipeline: permanent sink failure (DLQ not implemented yet): %w", err)
	}
	return fmt.Errorf("pipeline: sink write failed (failure=%s hint=%s): %w",
		failure, hint, err)
}
