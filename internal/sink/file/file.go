// Package file 是本地文件 sink，按"一条记录一个文件"落盘：
//
//	<dir>/<id 前 2 位>/<id>.json
//
// 这样写天然满足 Exact 幂等：同一条记录写两次，就是覆盖同一个路径，
// 结果和写一次完全一致。它不需要任何索引，也不需要在内存里维护去重窗口，
// 因此在崩溃后依然成立——这一点是它比"给自己加个 LRU 去重表"强的地方。
//
// 代价是 inode 数量等于记录数量。因此它适合作为 v0/v1 的验证用 sink
// 和"必须真的不重"的落地场合，不适合海量生产写入。
//
// TODO(v2)：生产形态应改为"按流滚动的大文件 + 落盘去重索引"，
// 或者直接换成 ES / S3 这类原生支持按 id 覆盖写的下游。
package file

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"logagent/internal/durable"
	"logagent/internal/record"
	"logagent/internal/sink"
)

// Sink 把每条记录写成一个文件。
type Sink struct {
	dir string
}

// New 创建 sink。dir 不存在时会在写入时按需创建。
func New(dir string) (*Sink, error) {
	if dir == "" {
		return nil, fmt.Errorf("file sink: empty dir")
	}
	created, err := ensureDir(dir)
	if err != nil {
		return nil, err
	}
	if created {
		if err := durable.SyncParent(dir); err != nil {
			return nil, err
		}
		if err := durable.SyncDir(dir); err != nil {
			return nil, err
		}
	}
	return &Sink{dir: dir}, nil
}

// ensureDir 创建目录并报告它是否是本次新建的。
//
// 只有“新建”时才需要 fsync 父目录；每次写都 fsync 目录会明显放大
// 小文件 sink 的成本。
func ensureDir(dir string) (created bool, err error) {
	if _, statErr := os.Stat(dir); statErr == nil {
		return false, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return false, fmt.Errorf("file sink: stat %s: %w", dir, statErr)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, fmt.Errorf("file sink: mkdir %s: %w", dir, err)
	}
	return true, nil
}

// Name 实现 sink.Sink。
func (s *Sink) Name() string { return "file" }

// Idempotency：按 id 覆盖写，同一条记录写两次结果一致。
func (s *Sink) Idempotency() sink.Idempotency { return sink.Exact }

// Write 实现 sink.Sink。
//
// 逐条写、逐条跑。批次语义是"全部成功才返回 nil"：
// 中途失败时已经写进去的文件会因为幂等性在重试时被覆盖，因此安全。
func (s *Sink) Write(ctx context.Context, batch []record.Record) error {
	for _, r := range batch {
		if err := ctx.Err(); err != nil {
			return &sink.SinkError{Op: "file sink write", Failure: sink.Retryable, Err: err}
		}
		if err := s.writeOne(r); err != nil {
			return err
		}
	}
	return nil
}

// writeOne 用 "临时文件 + fsync + rename" 保证原子性。
//
// 直接 O_TRUNC 覆盖原文件的话，进程在写一半时被杀会留下半个 JSON，
// 而那个文件路径对应的是一个"已经确认过"的 id——下次重试会覆盖它，
// 但如果再也没重试（比如这条记录已经被 ack），就永久留下垃圾。
// rename 在同一个文件系统内是原子的，不存在中间态。
func (s *Sink) writeOne(r record.Record) error {
	id := r.Key().ID()

	dir := filepath.Join(s.dir, id[:2])
	created, err := ensureDir(dir)
	if err != nil {
		return &sink.SinkError{Op: "file sink mkdir", Failure: sink.Retryable, Err: err}
	}
	if created {
		// 子目录是新建的：先让父目录记住它，再让子目录本身落盘。
		if err := durable.SyncDir(s.dir); err != nil {
			return &sink.SinkError{Op: "file sink fsync parent dir", Failure: sink.Retryable, Err: err}
		}
		if err := durable.SyncDir(dir); err != nil {
			return &sink.SinkError{Op: "file sink fsync new dir", Failure: sink.Retryable, Err: err}
		}
	}

	b, err := json.Marshal(sink.ToWire(r))
	if err != nil {
		return &sink.SinkError{Op: "file sink marshal", Failure: sink.Retryable, Err: err}
	}
	b = append(b, '\n')

	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return &sink.SinkError{Op: "file sink create temp", Failure: sink.Retryable, Err: err}
	}
	tmpName := tmp.Name()
	// 失败路径上清理临时文件；成功 rename 后把 tmpName 置空，避免误删。
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return &sink.SinkError{Op: "file sink write temp", Failure: sink.Retryable, Err: err}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return &sink.SinkError{Op: "file sink fsync temp", Failure: sink.Retryable, Err: err}
	}
	if err := tmp.Close(); err != nil {
		return &sink.SinkError{Op: "file sink close temp", Failure: sink.Retryable, Err: err}
	}

	if err := os.Rename(tmpName, filepath.Join(dir, id+".json")); err != nil {
		return &sink.SinkError{Op: "file sink rename", Failure: sink.Retryable, Err: err}
	}
	tmpName = ""
	// rename 只保证目录内容的原子替换；目录项本身要 fsync 之后才抗掉电。
	if err := durable.SyncDir(dir); err != nil {
		return &sink.SinkError{Op: "file sink fsync dir", Failure: sink.Retryable, Err: err}
	}
	return nil
}

// Close 实现 sink.Sink。无内部缓冲需要刷出。
func (s *Sink) Close(ctx context.Context) error { return nil }
