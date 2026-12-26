package pipeline

import (
	"context"
	"errors"
	"fmt"
	"time"

	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/state"
)

// DLQWriter 是 Pipeline 需要的 DLQ 能力。生产实现是 internal/dlq.Writer；
// 测试可以注入返回错误或阻塞的假实现。没有注入时，永久失败会失败关闭：
// 不 ack、不跳过、不继续发送后续记录。
type DLQWriter interface {
	Write(ctx context.Context, r record.Record, cause error) error
}

// 重试退避参数是内部常量：不新增配置项，也不暴露 CLI/环境变量开关。
const (
	initialRetryWait = 200 * time.Millisecond
	maxRetryWait     = 30 * time.Second
)

// maxLogErrorBytes 是 warning 里错误摘要的字节上限。记录载荷绝不能进日志。
const maxLogErrorBytes = 512

// defaultRetryWait 是生产路径的等待实现：可被 context 取消。
func defaultRetryWait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// retryBackoff 维护 Retryable 的指数退避序列：200ms 起，逐次翻倍，封顶 30s。
// 不引入 jitter，成功或永久失败记录移出后清零。
type retryBackoff struct {
	next time.Duration
}

func (b *retryBackoff) reset() { b.next = 0 }

func (b *retryBackoff) delay() time.Duration {
	if b.next <= 0 {
		b.next = initialRetryWait
	}
	d := b.next
	if b.next >= maxRetryWait {
		b.next = maxRetryWait
	} else {
		b.next *= 2
		if b.next > maxRetryWait {
			b.next = maxRetryWait
		}
	}
	return d
}

// deliverBatch 处理一个逻辑批次，直到所有记录都有归宿，然后对原批次批尾
// ack 一次（也可能因为取消或永久错误不 ack 就返回）。
//
// 处理规则
//
//   - Retryable/Backoff：不设上限，退避后重试当前 pending；不推进水位。
//   - Permanent 且批次只剩一条：索引缺失/非法不再有歧义，直接按这一条的
//     失败分类处理（Permanent → DLQ 并跳过；Retryable/Backoff → 重试）。
//   - Permanent 且带合法索引：只把 pending[Index] 写入 DLQ、fsync、移除，
//     然后重发 pending 中所有其他记录（包括索引之前的记录）。
//   - Permanent 但没有可靠索引（HasIndex=false、非 RecordError）、或索引
//     非法：改为逐条发送当前 pending 定位永久失败。HasIndex=false 不告警；
//     HasIndex=true 但索引越界必须告警。逐条模式只作用于当前逻辑批次。
//   - DLQ 写入/fsync 失败：不 ack、不继续发送后续记录，返回永久错误。
//   - 取消优先于失败分类：ctx 已取消或错误是 context.Canceled 时，不把
//     这次失败当作 Permanent 写 DLQ。已经在途的单次写若成功返回，并且
//     整个逻辑批次的所有记录都已成功送达或已 fsync 进 DLQ，才允许 ack。
//   - 所有记录都已进 DLQ（pending 为空）时不再调用 sink.Write，但仍执行
//     一次原批次批尾 ack。
func (p *Pipeline) deliverBatch(ctx context.Context, batch []record.Record, ack state.Batch) error {
	pending := append([]record.Record(nil), batch...)
	var backoff retryBackoff
	isolated := false

	for {
		if len(pending) == 0 {
			// 所有记录都有归宿：sink 已确认或永久失败记录已 fsync 进 DLQ。
			// 即使 ctx 已取消，只要这是在途成功返回后的完整归宿，也允许
			// 完成这一次 ack。
			if err := p.st.Acknowledge(ctx, ack); err != nil {
				return fmt.Errorf("pipeline: acknowledge %s: %w", ack.Stream, err)
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		if !isolated {
			err := p.snk.Write(ctx, pending)
			if err == nil {
				backoff.reset()
				if p.testAfterSinkWrite != nil {
					p.testAfterSinkWrite()
				}
				// 整批成功：所有记录都有归宿，可以对原批次批尾 ack。
				if aerr := p.st.Acknowledge(ctx, ack); aerr != nil {
					return fmt.Errorf("pipeline: acknowledge %s: %w", ack.Stream, aerr)
				}
				return nil
			}
			p.addSendFailure()
			if p.canceled(ctx, err) {
				return context.Canceled
			}
			if errors.Is(err, sink.ErrUnsafeOutput) {
				return err
			}
			failure, hint := sink.Classify(err)

			if failure != sink.Permanent {
				p.addRetryFailure()
				if werr := p.waitRetry(ctx, &backoff, failure, hint); werr != nil {
					return werr
				}
				continue
			}

			// Permanent：只剩一条时索引不再有歧义，直接按该条处理。
			if len(pending) == 1 {
				if re, ok := recordError(err); ok && re.HasIndex && !validIndex(re.Index, len(pending)) {
					p.warnBadIndex(re.Index, len(pending), err)
				}
				if derr := p.writeDLQ(ctx, pending[0], err); derr != nil {
					return derr
				}
				backoff.reset()
				pending = pending[:0]
				continue
			}

			re, ok := recordError(err)
			if ok && re.HasIndex {
				if validIndex(re.Index, len(pending)) {
					if derr := p.writeDLQ(ctx, pending[re.Index], err); derr != nil {
						return derr
					}
					backoff.reset()
					pending = append(pending[:re.Index], pending[re.Index+1:]...)
					continue
				}
				// 有索引但越界：sink 实现错误。告警后降级为逐条定位，
				// 不能猜、不能删错记录、不能把整批写 DLQ。
				p.warnBadIndex(re.Index, len(pending), err)
				isolated = true
				continue
			}
			// 没有可靠索引（RecordError.HasIndex=false，或只有 SinkError /
			// 未包装错误）：合法降级，不告警，改为逐条发送来定位。
			isolated = true
			continue
		}

		// 逐条模式：只发送当前这一条，定位它的失败分类。
		rec := pending[0]
		err := p.snk.Write(ctx, []record.Record{rec})
		if err == nil {
			backoff.reset()
			if p.testAfterSinkWrite != nil {
				p.testAfterSinkWrite()
			}
			pending = pending[1:]
			continue
		}
		p.addSendFailure()
		if p.canceled(ctx, err) {
			return context.Canceled
		}
		if errors.Is(err, sink.ErrUnsafeOutput) {
			return err
		}
		failure, hint := sink.Classify(err)
		if failure != sink.Permanent {
			p.addRetryFailure()
			if werr := p.waitRetry(ctx, &backoff, failure, hint); werr != nil {
				return werr
			}
			continue
		}

		// 单条批次中的非法索引仍是 sink 实现错误，需要可见；但它不再
		// 影响该条记录的处理，也不会造成“非法索引 → 逐条 → 还是非法索引”
		// 的死循环。
		if re, ok := recordError(err); ok && re.HasIndex && !validIndex(re.Index, 1) {
			p.warnBadIndex(re.Index, 1, err)
		}
		if derr := p.writeDLQ(ctx, rec, err); derr != nil {
			return derr
		}
		backoff.reset()
		pending = pending[1:]
	}
}

func (p *Pipeline) waitRetry(ctx context.Context, backoff *retryBackoff, failure sink.Failure, hint time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var d time.Duration
	if failure == sink.Backoff && hint > 0 {
		d = hint
	} else {
		d = backoff.delay()
	}
	wait := p.retryWait
	if wait == nil {
		wait = defaultRetryWait
	}
	if err := wait(ctx, d); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func (p *Pipeline) writeDLQ(ctx context.Context, rec record.Record, cause error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.dlq == nil {
		return fmt.Errorf("pipeline: permanent sink failure for key %s but no DLQ writer is configured: %w",
			rec.Key().ID(), cause)
	}
	if err := p.dlq.Write(ctx, rec, cause); err != nil {
		// 取消优先于 DLQ 错误：取消导致的停止是正常退出（退出码 0）。
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return fmt.Errorf("pipeline: write DLQ for %s: %w", rec.Key().ID(), err)
	}
	// 每条记录完整写入并 fsync 成功后才计数；之后才允许移除/跳过它。
	p.addDLQRecord()
	p.logDLQWarning(rec, cause)
	if p.testAfterDLQWrite != nil {
		p.testAfterDLQWrite()
	}
	return nil
}

func recordError(err error) (*sink.RecordError, bool) {
	var re *sink.RecordError
	if errors.As(err, &re) {
		return re, true
	}
	return nil, false
}

func validIndex(idx, batchLen int) bool {
	return idx >= 0 && idx < batchLen
}

func (p *Pipeline) canceled(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled)
}

// logDLQWarning 为每条成功写入 DLQ 的记录输出至少一条 warning。
// 只包含 stream、幂等键、failure 与截断后的错误摘要，不包含记录载荷。
func (p *Pipeline) logDLQWarning(rec record.Record, cause error) {
	if p.log == nil {
		return
	}
	p.log.Warn("record written to dead-letter queue",
		"stream", rec.Stream,
		"key", rec.Key().ID(),
		"failure", sink.Permanent.String(),
		"error", errorSummary(cause),
	)
}

// warnBadIndex 让 sink 的索引实现错误可见，但绝不据此删除记录或退出。
func (p *Pipeline) warnBadIndex(idx, batchLen int, cause error) {
	if p.log == nil {
		return
	}
	name := p.snk.Name()
	p.log.Warn("sink reported an out-of-range record index; falling back to per-record delivery",
		"sink", name,
		"index", idx,
		"batch_size", batchLen,
		"error", errorSummary(cause),
	)
}

// errorSummary 生成最多 maxLogErrorBytes 字节的错误摘要。
func errorSummary(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if len(s) <= maxLogErrorBytes {
		return s
	}
	return s[:maxLogErrorBytes]
}
