// Package sink 定义"日志下游"的窄契约。
//
// 关键设计（决策 D4）：agent 核心【不实现去重】。
//
// 去重是 sink 的责任。核心只承诺两件事：
//
//	P1  至少一次投递：进度已推进的记录，必然至少一次到达。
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
	// Retryable：暂时性失败（连接重置、5xx、超时）。退避后重试同一批。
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

// Classify 把任意错误归类。未包装成 SinkError 的错误一律视为 Retryable——
// 因为"未知"的最安全解释是"可能只是暂时故障"，而不是"永久失败"。
func Classify(err error) (Failure, time.Duration) {
	if err == nil {
		return Retryable, 0
	}
	var se *SinkError
	if errors.As(err, &se) {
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
	// v0.1.1 现状：只用于启动日志与文档承诺，核心尚未据此调整
	// 重试策略（进程内重试/DLQ 要等 v1）。因此把它当“声明”，
	// 不要当“已经生效的去重保证”。
	Idempotency() Idempotency

	// Write 交付一批记录。
	//
	// 契约（三条，每条都是踩过坑的）：
	//
	//  1. 返回 nil 表示【这批已经持久化】。只有 nil 才能让确认水位前进（I1）。
	//
	//  2. 批次是原子单位：要么全部成功，要么整体返回错误由核心整批重试。
	//     不支持"部分成功"——那会让确认水位无法单调推进，并且需要记录
	//     "第 3/7/9 条没成功"这种状态，会毁掉恢复逻辑的简洁性。
	//     （除非 sink 原生支持逐条 ack。）
	//
	//  3. 实现必须幂等或能容忍重试：核心可能因为崩溃恢复而重发已成功的批次。
	//
	// ctx 被取消时实现应尽快返回；但如果请求已经发出去了，
	// 宁可返回可重试错误，也不要假装成功——假装成功会导致真的丢数据。
	Write(ctx context.Context, batch []record.Record) error

	// Close 刷出内部缓冲并释放资源。核心在退出前调用它。
	Close(ctx context.Context) error
}
