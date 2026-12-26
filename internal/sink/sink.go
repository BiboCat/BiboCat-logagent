// Package sink 定义"日志下游"的窄契约。
//
// 关键设计（决策 D4）：agent 核心【不实现去重】。
//
// 去重是 sink 的责任。核心只承诺两件事：
//
//	P1  至少一次投递：agent 读取过的记录最终至少在 sink 出现一份。
//	P2  幂等键稳定：同一条记录的任何一次重发，record.Key.ID() 完全相同。
//
// 这样新增一个 sink 永远是纯增量：不需要改核心、不需要重测崩溃恢复路径。
// 如果让核心去实现去重，那么每加一个 sink 就要改一次核心——
// "平行添加 sink" 就成了幻想。
package sink

import (
	"context"
	"errors"
	"fmt"
	"time"

	"logagent/internal/record"
)

// Idempotency 声明一个 sink 能以什么强度吃掉重复。
//
// 这个声明会直接决定整条链路的对外承诺，所以必须诚实填写。
// 谎报 Exact 会让用户以为永远不会重复，而实际上重复会被当成 agent 的 bug 报上来。
type Idempotency int

const (
	// Exact：按 record.Key.ID() 覆盖写，同一条写两次结果一致。
	//
	//	例：Elasticsearch（PUT /index/_doc/<id>）、S3（对象名由 id 推导）、
	//	    本地文件 sink（一个 id 一个文件）。
	//	承诺：整条链路对外承诺 "效果上不重复"（P3 成立）。
	Exact Idempotency = iota

	// Eventual：有去重能力，但最终一致，读的瞬间可能看到重复。
	//
	//	例：ClickHouse ReplacingMergeTree（查询时未合并就会看到两份）。
	//	承诺：最终不重复，但中间态会重复。
	Eventual

	// None：纯 append，写两次就是两条。
	//
	//	例：Kafka 普通 topic、Loki、通用 HTTP 接口。
	//	承诺：本链路只能承诺 "至少一次"。必须在文档里明说，
	//	      否则用户会把重复当 bug 报。
	None
)

func (i Idempotency) String() string {
	switch i {
	case Exact:
		return "exact"
	case Eventual:
		return "eventual"
	case None:
		return "none"
	default:
		return fmt.Sprintf("Idempotency(%d)", int(i))
	}
}

// Failure 是对错误的分类。核心据此决定"怎么活下去"。
type Failure int

const (
	// Retryable：暂时性失败（连接重置、5xx、超时）。退避后重试当前待发送记录。
	Retryable Failure = iota

	// Backoff：对端明确要求放慢（429 带 Retry-After）。按 Hint 等待后重试。
	Backoff

	// Permanent：这条记录本身不可能成功（字段类型非法、被对端按 schema 拒绝）。
	//
	// 必须进死信队列并跳过，否则一条毒记录会【永久堵死整条流】——
	// 因为确认水位不敢越过它（不变量 I3 禁止跳批）。
	// 这是很容易漏掉的一条，也是最致命的一条。
	Permanent
)

func (f Failure) String() string {
	switch f {
	case Retryable:
		return "retryable"
	case Backoff:
		return "backoff"
	case Permanent:
		return "permanent"
	default:
		return fmt.Sprintf("Failure(%d)", int(f))
	}
}

// SinkError 让 adapter 能把"哪一类失败"带上来。
//
// 缺少分类的错误等于没有错误：核心不知道是该退避、该重试、还是该进 DLQ。
type SinkError struct {
	Op      string // 形如 "http post /_bulk"，用于日志
	Failure Failure
	Hint    time.Duration // 仅 Failure==Backoff 时有意义
	Err     error
}

func (e *SinkError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("sink: %s: %s", e.Op, e.Failure)
	}
	return fmt.Sprintf("sink: %s: %s: %v", e.Op, e.Failure, e.Err)
}

func (e *SinkError) Unwrap() error { return e.Err }

// RecordError 是 Sink 的可选错误类型：在整批失败的同时指出一条永久失败的记录。
//
// 契约：
//
//   - Index 是【本次 Write 收到的切片】内的 0 基位置，不是原始逻辑批次的位置。
//     移除记录后再次发送时，索引必须按当前传入的切片重新计算。
//   - Index 只指出那条永久失败记录，【不表示它之前的记录已经成功】。
//     返回错误时可能已经写入任意一部分记录，调用方必须重发其余 pending。
//   - HasIndex 显式表示 Index 是否有意义；不能用 Index 的零值表示“没有索引”。
//     HasIndex == false 是合法的“无可靠索引”降级，调用方应逐条定位。
//   - HasIndex == true 但索引为负或越界属于 Sink 实现错误；调用方不得据此
//     删除任何记录，应记 warning 后逐条定位。
//   - 一次 Write 只通过一个 RecordError 报告一条永久失败；发现多条或无法确定
//     数量时返回 HasIndex == false 的 Permanent（或等价的 SinkError）。
//   - 只有 Failure == Permanent 时才使用 Index；Retryable/Backoff 即使带了
//     索引也忽略索引，重试当前待发送记录，不得写 DLQ。
//   - 当批次只剩一条记录时，索引缺失或非法不再有“指哪条”的歧义，调用方直接
//     按这一条的失败分类处理，避免无限降级。
//
// RecordError 与 SinkError 嵌套时，只要 errors.As 能找到 RecordError，
// 就以 RecordError 的 Failure/Hint/HasIndex/Index 为准。
type RecordError struct {
	Op       string // 形如 "http post /_bulk"，用于日志
	Index    int    // 本次 Write 收到切片内的 0 基索引
	HasIndex bool   // Index 是否有意义
	Failure  Failure
	Hint     time.Duration // 仅 Failure==Backoff 时有意义
	Err      error
}

func (e *RecordError) Error() string {
	op := e.Op
	if op == "" {
		op = "write"
	}
	if e.Err == nil {
		if e.HasIndex {
			return fmt.Sprintf("sink: %s: %s: record[%d]", op, e.Failure, e.Index)
		}
		return fmt.Sprintf("sink: %s: %s", op, e.Failure)
	}
	if e.HasIndex {
		return fmt.Sprintf("sink: %s: %s: record[%d]: %v", op, e.Failure, e.Index, e.Err)
	}
	return fmt.Sprintf("sink: %s: %s: %v", op, e.Failure, e.Err)
}

func (e *RecordError) Unwrap() error { return e.Err }

func validFailure(f Failure) bool {
	return f == Retryable || f == Backoff || f == Permanent
}

// Classify 把任意错误归类。优先级固定为：RecordError → SinkError → 未知。
//
//   - errors.As 能找到一个 *RecordError 时，以它的 Failure/Hint 为准，无论它
//     被 SinkError 包在里面还是包着 SinkError。
//   - 其次找 *SinkError。
//   - 未包装或无法识别的错误一律视为 Retryable——"未知"的最安全解释是
//     "可能只是暂时故障"，而不是"永久失败"。
//   - 未知的 Failure 枚举值同样按 Retryable 处理，不能送进 DLQ。
func Classify(err error) (Failure, time.Duration) {
	if err == nil {
		return Retryable, 0
	}
	var re *RecordError
	if errors.As(err, &re) {
		if !validFailure(re.Failure) {
			return Retryable, 0
		}
		return re.Failure, re.Hint
	}
	var se *SinkError
	if errors.As(err, &se) {
		if !validFailure(se.Failure) {
			return Retryable, 0
		}
		return se.Failure, se.Hint
	}
	return Retryable, 0
}

// Sink 是日志的去处。
type Sink interface {
	// Name 用于日志和指标。
	Name() string

	// Idempotency 声明去重强度。
	//
	// 当前版本：只用于启动日志与文档承诺，核心的重试与 DLQ 策略不据此
	// 改变。因此把它当“声明”，不要当“已经生效的去重保证”。
	Idempotency() Idempotency

	// Write 交付一批记录。
	//
	// 契约（每条都是踩过坑的）：
	//
	//  1. 返回 nil 表示【整个传入批次已经持久化】。只有全部记录都有归宿
	//     （本批成功，或永久失败记录已写入 DLQ）才能让确认水位前进（I1）。
	//
	//  2. 返回错误时，这批可能已经写入任意一部分记录。调用方不能假设索引之前
	//     的前缀已经成功，必须重发 pending 中所有未确认记录；允许因此产生
	//     重复，sink 按 record.Key.ID() 去重。不能因部分成功提前确认。
	//
	//  3. 批次仍是成功单位，但为了定位永久失败，调用方可以对同一个逻辑批次
	//     多次调用 Write，也可能改为逐条发送。实现必须接受长度为 1 的批次，
	//     并允许同一个逻辑批次被调用多次。
	//
	//  4. 一次 Write 最多通过一个 RecordError 报告一条永久失败。只有确认本次
	//     只有一条时才能带索引；多条或数量不确定时返回 HasIndex == false 的
	//     Permanent 错误，由调用方逐条定位。索引只指出永久失败记录，不代表
	//     它之前的记录已经成功。
	//
	//  5. 实现必须幂等或能容忍重试：核心可能因为崩溃恢复而重发已成功的批次。
	//
	// ctx 被取消时实现应尽快返回；但如果请求已经发出去了，
	// 宁可返回可重试错误，也不要假装成功——假装成功会导致真的丢数据。
	Write(ctx context.Context, batch []record.Record) error

	// Close 刷出内部缓冲并释放资源。核心在退出前调用它。
	Close(ctx context.Context) error
}

// ErrUnsafeOutput 表示下游目标本身已被替换或不再私有。
// 这不是某条记录的问题，因此既不能重试也不能写入 DLQ。
var ErrUnsafeOutput = errors.New("unsafe output")
