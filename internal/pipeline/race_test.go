package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source/logfile"
)

// nopSink 只接受数据，不做任何持久化；并发测试关心的是 race，不是内容。
type nopSink struct{}

func (nopSink) Name() string                  { return "nop" }
func (nopSink) Idempotency() sink.Idempotency { return sink.None }
func (nopSink) Write(context.Context, []record.Record) error {
	return nil
}
func (nopSink) Close(context.Context) error { return nil }

// TestConcurrentSnapshotHeartbeatRotationNoRace 在真实 logfile.Source 上
// 同时跑 Pipeline.Run、定时心跳、Snapshot/SIGUSR1 模拟、持续写入和 rename
// 轮转。配合 go test -race 使用，锁定 plan 第 1–3 条的并发边界。
func TestConcurrentSnapshotHeartbeatRotationNoRace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("seq=0\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	src, err := logfile.New("race", path, time.Millisecond, 1024, 1<<20,
		logfile.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("logfile.New: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })

	p := New(wrapForPipeline(t, src), nopSink{}, newTracker(t), testLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	// 模拟 SIGUSR1 / 外部查询：并发 Snapshot + LogStats。
	snapDone := make(chan struct{})
	go func() {
		defer close(snapDone)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = p.Snapshot()
				p.LogStats("sigusr1")
			}
		}
	}()

	// 持续写入 + 周期 rename 轮转。
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		n := 1
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
				if err == nil {
					_, _ = fmt.Fprintf(f, "seq=%d\n", n)
					_ = f.Close()
					n++
				}
				if i%5 == 0 {
					_ = os.Rename(path, fmt.Sprintf("%s.%d", path, i))
					_ = os.WriteFile(path, []byte(fmt.Sprintf("seq=%d\n", n)), 0o600)
					n++
				}
			}
		}
	}()

	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run 未在 5 秒内返回")
	}
	<-snapDone
	<-writeDone

	// 留一点时间让任何泄漏的后台 goroutine 暴露；随后关闭 source。
	// 如果 Run 没有 join heartbeat / SIGUSR1 循环，这里会与 Snapshot 竞争。
	time.Sleep(10 * time.Millisecond)
	if err := src.Close(); err != nil {
		t.Fatalf("src.Close: %v", err)
	}
}
