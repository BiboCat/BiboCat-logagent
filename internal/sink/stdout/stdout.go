// Package stdout 把记录以 JSON Lines 写到任意 io.Writer（通常是 os.Stdout）。
//
// 典型用法是交给 systemd/journald 或容器 runtime 收走，实现零配置可用。
//
// 【不持久化】stdout 自身不做 fsync，也不保证下游一定收走。它适合调试
// 和“由 journald 负责落盘”的部署；要求 agent 侧确认持久化的场景必须用
// file / recorder。sink.type 因此是必填项，不再默认 stdout。
package stdout

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"logagent/internal/record"
	"logagent/internal/sink"
)

// Sink 把每条记录编码成一行 JSON。
type Sink struct {
	mu  sync.Mutex
	enc *json.Encoder
}

// New 创建 sink。传 os.Stdout 即可。
func New(w io.Writer) *Sink {
	return &Sink{enc: json.NewEncoder(w)}
}

// Name 实现 sink.Sink。
func (s *Sink) Name() string { return "stdout" }

// Idempotency：标准输出是纯 append 的字节流，写两次就是两行，无法去重。
//
// 所以这条链路对外只能承诺"至少一次"。这也是为什么 stdout 适合调试、
// 不适合作为要求"不重"的生产落点。
func (s *Sink) Idempotency() sink.Idempotency { return sink.None }

// Write 实现 sink.Sink。
func (s *Sink) Write(ctx context.Context, batch []record.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, r := range batch {
		if err := ctx.Err(); err != nil {
			// 已取消：这批不算成功，让核心重试（可能产生重复，但不会丢）。
			return &sink.SinkError{Op: "stdout write", Failure: sink.Retryable, Err: err}
		}
		if err := s.enc.Encode(sink.ToWire(r)); err != nil {
			return &sink.SinkError{
				Op:      fmt.Sprintf("stdout encode %s", r.Stream),
				Failure: sink.Retryable,
				Err:     err,
			}
		}
	}
	return nil
}

// Close 实现 sink.Sink。标准输出无需刷盘。
func (s *Sink) Close(ctx context.Context) error { return nil }
