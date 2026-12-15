// Package recorder 是"诚实的记录器"：它【不做任何去重】，
// 把收到的每一条记录（包括重复）原样写成 JSON Lines。
//
// 为什么需要它（而不是直接用一个带去重的文件 sink 来测）：
//
// 验收测试的断言必须放在测试侧做——
//
//	"对所有收到的记录按幂等键去重后，序号集合恰好等于 1..N"
//
// 如果拿一个自带去重的 sink 去测，你分不清失败到底是 agent 重发了，
// 还是你的去重实现写错了。这是两个独立的东西，必须分开验证。
//
// 因此 recorder 的 Idempotency() 返回 None：它假装自己什么都不会，
// 把 agent 真实发了几份全部记录下来。重复率这个指标就来自它。
package recorder

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/sink"
)

// Sink 把收到的所有记录追加写入一个文件。
type Sink struct {
	mu sync.Mutex
	f  *os.File
}

// New 打开（或创建）记录文件。用 O_APPEND，因此重启后可以接着写。
//
// 创建文件后 fsync 父目录：Write 里的 fsync 只保证文件数据落盘，
// 不保证“这个文件出现在目录里”。缺少这一步时，掉电后可能出现
// 记录已经 ack、recorder 文件却不存在的情况。
func New(path string) (*Sink, error) {
	dir := filepath.Dir(path)
	// 目录链上新建的每一级都要落盘：只 fsync 最终目录不保证中间目录
	// 在掉电后仍然存在，文件也就跟着不可达。
	if _, err := durable.EnsureDir(dir, 0o700); err != nil {
		return nil, fmt.Errorf("recorder: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("recorder: open %s: %w", path, err)
	}
	if err := durable.SyncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Sink{f: f}, nil
}

// Name 实现 sink.Sink。
func (s *Sink) Name() string { return "recorder" }

// Idempotency：不做去重，重复原样记录。
func (s *Sink) Idempotency() sink.Idempotency { return sink.None }

// Write 实现 sink.Sink。
//
// 注意末尾的 Sync()：sink 契约规定返回 nil 表示"这批已持久化"。
// 如果这里不落盘，崩溃测试会把 sink 自身的丢数据误报成 agent 丢数据，
// 你会花几天去查一个不存在的 bug。
func (s *Sink) Write(ctx context.Context, batch []record.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, r := range batch {
		b, err := json.Marshal(sink.ToWire(r))
		if err != nil {
			return &sink.SinkError{Op: "recorder marshal", Failure: sink.Retryable, Err: err}
		}
		b = append(b, '\n')
		if _, err := s.f.Write(b); err != nil {
			return &sink.SinkError{Op: "recorder write", Failure: sink.Retryable, Err: err}
		}
	}
	if err := s.f.Sync(); err != nil {
		return &sink.SinkError{Op: "recorder fsync", Failure: sink.Retryable, Err: err}
	}
	return nil
}

// Close 实现 sink.Sink。
func (s *Sink) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}
