package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"logagent/internal/pipeline"
	"logagent/internal/sink"
	"logagent/internal/source"
)

func TestExitCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, 0},
		{"canceled", context.Canceled, 0},
		{"wrapped canceled", fmt.Errorf("run: %w", context.Canceled), 0},
		{"source gone", fmt.Errorf("pipeline: %w", source.ErrSourceGone), 3},
		{"line too long", fmt.Errorf("pipeline: %w", source.ErrLineTooLong), 1},
		{"handoff lost", fmt.Errorf("pipeline: %w", source.ErrHandoffLost), 1},
		{"sink retryable", &pipeline.SinkWriteError{Failure: sink.Retryable, Err: errors.New("x")}, 2},
		{"sink backoff", &pipeline.SinkWriteError{Failure: sink.Backoff, Err: errors.New("x")}, 2},
		{"sink permanent", &pipeline.SinkWriteError{Failure: sink.Permanent, Err: errors.New("x")}, 1},
		{"generic", errors.New("boom"), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := exitCode(c.err); got != c.want {
				t.Fatalf("exitCode(%v) = %d，期望 %d", c.err, got, c.want)
			}
		})
	}
}

// TestSignalLoopStopJoins 锁定 plan 第 2 条：main 的 SIGUSR1 循环必须
// 可取消、可 join，Stop 之后不会再有回调执行。
func TestSignalLoopStopJoins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan os.Signal, 1)
	var count atomic.Int64
	loop := startSignalLoop(ctx, ch, func() { count.Add(1) })

	ch <- os.Interrupt
	deadline := time.Now().Add(2 * time.Second)
	for count.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if count.Load() != 1 {
		t.Fatalf("信号回调没有执行，count=%d", count.Load())
	}

	loop.Stop()
	// Stop 已经 join；再发信号不应再触发回调。
	ch <- os.Interrupt
	time.Sleep(10 * time.Millisecond)
	if count.Load() != 1 {
		t.Fatalf("Stop 之后仍有回调执行，count=%d", count.Load())
	}
	loop.Stop() // 重复 Stop 必须安全
}
