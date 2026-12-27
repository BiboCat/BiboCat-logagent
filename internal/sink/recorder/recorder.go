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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/sink"
)

// Sink 把收到的所有记录追加写入一个文件。
type Sink struct {
	mu    sync.Mutex
	f     *os.File
	ready bool
	write func([]byte) (int, error)
}

// New 打开（或创建）记录文件。用 O_APPEND，因此重启后可以接着写。
//
// 创建文件后 fsync 父目录：Write 里的 fsync 只保证文件数据落盘，
// 不保证“这个文件出现在目录里”。缺少这一步时，掉电后可能出现
// 记录已经 ack、recorder 文件却不存在的情况。
func New(path string) (*Sink, error) { return OpenInspected(path, nil) }
func OpenInspected(path string, tail *durable.Tail) (*Sink, error) {
	dir := filepath.Dir(path)
	// 目录链上新建的每一级都要落盘：只 fsync 最终目录不保证中间目录
	// 在掉电后仍然存在，文件也就跟着不可达。
	if e := durable.NoLinks(dir); e != nil {
		return nil, e
	}
	if _, err := durable.EnsureDir(dir, 0o700); err != nil {
		return nil, fmt.Errorf("recorder: %w", err)
	}
	flags := os.O_RDWR | os.O_APPEND
	if tail == nil {
		flags |= os.O_CREATE
	}
	f, err := durable.OpenPrivate(path, flags, 0600)
	if err != nil {
		return nil, fmt.Errorf("recorder: open %s: %w", path, err)
	}
	if err := durable.SyncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	s := &Sink{f: f}
	if tail != nil {
		if e := tail.Apply(f); e != nil {
			f.Close()
			return nil, fmt.Errorf("recorder %s: %w", path, e)
		}
		s.ready = true
	} else if err := s.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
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

	if s.f == nil {
		return os.ErrClosed
	}
	if e := durable.Verify(s.f); e != nil {
		return fmt.Errorf("%w: %w", sink.ErrUnsafeOutput, e)
	}
	if !s.ready {
		if err := s.recover(); err != nil {
			return fmt.Errorf("%w: recorder repair: %w", sink.ErrUnsafeOutput, err)
		}
	}
	for _, r := range batch {
		b, err := json.Marshal(sink.ToWire(r))
		if err != nil {
			return &sink.SinkError{Op: "recorder marshal", Failure: sink.Retryable, Err: err}
		}
		b = append(b, '\n')
		write := s.write
		if write == nil {
			write = s.f.Write
		}
		n, err := write(b)
		if n != len(b) && err == nil {
			err = io.ErrShortWrite
		}
		if err != nil {
			s.ready = false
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

func checkLine(b []byte, line *io.SectionReader) error {
	if b == nil {
		small, fields, e := durable.CompactLine(line, &sink.WireRecord{}, "data", "stream", "data_b64")
		if e != nil {
			return e
		}
		b = small
		var block [4]byte
		var decoded [3]byte
		n := 0
		ended := false
		e = fields["data_b64"].ReadChunks(func(s string) error {
			for i := 0; i < len(s); i++ {
				c := s[i]
				if c == '\r' || c == '\n' {
					continue
				}
				if ended {
					return errors.New("invalid data_b64 after padding")
				}
				block[n] = c
				n++
				if n == 4 {
					if _, e := base64.StdEncoding.Decode(decoded[:], block[:]); e != nil {
						return e
					}
					ended = block[3] == '='
					n = 0
				}
			}
			return nil
		})
		if e != nil {
			return e
		}
		if n != 0 {
			return errors.New("incomplete data_b64")
		}
	}
	var r sink.WireRecord
	if e := json.Unmarshal(b, &r); e != nil {
		return e
	}
	var fields map[string]json.RawMessage
	if e := json.Unmarshal(b, &fields); e != nil {
		return e
	}
	for _, k := range []string{"stream", "epoch", "offset", "length", "width", "read_at", "data"} {
		if len(fields[k]) == 0 || bytes.Equal(fields[k], []byte("null")) {
			return fmt.Errorf("missing or null %s", k)
		}
	}
	if bytes.Equal(fields["data_b64"], []byte("null")) {
		return errors.New("null data_b64")
	}
	_, err := base64.StdEncoding.DecodeString(r.DataB64)
	return err
}
func Inspect(path string) (*durable.Tail, error) {
	f, e := durable.OpenPrivate(path, os.O_RDONLY, 0)
	if errors.Is(e, os.ErrNotExist) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	defer f.Close()
	var tail durable.Tail
	if e = tail.Inspect(f, checkLine); e != nil {
		return nil, fmt.Errorf("recorder %s: %w", path, e)
	}
	return &tail, nil
}
func (s *Sink) recover() error {
	if _, e := s.f.Seek(0, io.SeekStart); e != nil {
		return e
	}
	if e := durable.ScanLines(s.f, true, checkLine); e != nil {
		return fmt.Errorf("recorder %s: %w", s.f.Name(), e)
	}
	if _, e := s.f.Seek(0, io.SeekEnd); e != nil {
		return e
	}
	s.ready = true
	return nil
}
