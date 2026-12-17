package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"logagent/internal/pipeline"
	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/source"
	"logagent/internal/state"
)

// helperStore 是不落盘的状态存储；子进程只验证超时预算，不验证持久化。
type helperStore struct{}

func (helperStore) Load() (map[record.StreamID]state.Position, error) {
	return map[record.StreamID]state.Position{}, nil
}
func (helperStore) Append(state.Position) error { return nil }
func (helperStore) Close() error                { return nil }

// helperSource 按 mode 模拟“忽略 ctx 永久阻塞的源”和“正常等待取消的源”。
type helperSource struct{ mode string }

func (s *helperSource) ID() record.StreamID        { return "file://helper@/tmp/app.log" }
func (s *helperSource) Resume(source.Cursor) error { return nil }
func (s *helperSource) Close() error               { return nil }

func (s *helperSource) Next(ctx context.Context) ([]byte, source.Cursor, error) {
	switch s.mode {
	case "source":
		fmt.Fprintln(os.Stdout, "BLOCKED")
		select {} // 故意忽略 ctx，验证看门狗不依赖业务 goroutine 响应取消
	case "sink-write":
		return []byte("hello\n"), "c1", nil
	default:
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
}

// helperSink 按 mode 模拟阻塞的 Write / Close。
type helperSink struct{ mode string }

func (s *helperSink) Name() string                  { return "helper" }
func (s *helperSink) Idempotency() sink.Idempotency { return sink.None }

func (s *helperSink) Write(ctx context.Context, batch []record.Record) error {
	if s.mode == "sink-write" {
		fmt.Fprintln(os.Stdout, "BLOCKED")
		select {} // 忽略 ctx
	}
	return nil
}

func (s *helperSink) Close(ctx context.Context) error {
	if s.mode == "sink-close" {
		fmt.Fprintln(os.Stdout, "BLOCKED")
		select {} // 忽略 ctx
	}
	return nil
}

// TestHelperProcess 是被父测试重新拉起的子进程入口：装配注入的
// Source/Sink，走与生产相同的 runPipeline + 看门狗 + 信号路径。
func TestHelperProcess(t *testing.T) {
	mode := os.Getenv("LOGAGENT_HELPER_MODE")
	if mode == "" {
		return
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	stopWatchdog := startShutdownWatchdog(ctx, shutdownTimeout)
	defer stopWatchdog()

	snapshotCh := make(chan os.Signal, 1)
	notifySnapshot(snapshotCh)
	defer signal.Stop(snapshotCh)

	tracker, err := state.New(helperStore{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "state.New:", err)
		os.Exit(1)
	}
	src := &helperSource{mode: mode}
	sk := &helperSink{mode: mode}
	p := pipeline.New(src, sk, tracker, logger)

	// 信号处理器与看门狗都已就绪，父进程看到这行后才会发 SIGTERM。
	fmt.Fprintln(os.Stdout, "STARTED")

	if err := runPipeline(ctx, p, sk, snapshotCh, logger); err != nil {
		os.Exit(exitCode(err))
	}
	os.Exit(0)
}

// TestShutdownBudgetSubprocess 锁定 plan 第 7–9 条：
// 阻塞的 Source / Sink.Write / Sink.Close 都不会让进程超过 5 秒预算，
// 超时退出码非 0；正常路径仍在预算内以 0 退出。
func TestShutdownBudgetSubprocess(t *testing.T) {
	cases := []struct {
		name         string
		mode         string
		waitFor      string
		expectTimout bool
	}{
		{"normal", "normal", "STARTED", false},
		{"blocked source", "source", "BLOCKED", true},
		{"blocked sink write", "sink-write", "BLOCKED", true},
		{"blocked sink close", "sink-close", "STARTED", true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$")
			cmd.Env = append(os.Environ(), "LOGAGENT_HELPER_MODE="+tc.mode)

			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("StdoutPipe: %v", err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Start(); err != nil {
				t.Fatalf("启动子进程: %v", err)
			}

			ready := make(chan struct{})
			go func() {
				sc := bufio.NewScanner(stdout)
				for sc.Scan() {
					if sc.Text() == tc.waitFor {
						close(ready)
						return
					}
				}
			}()

			select {
			case <-ready:
			case <-time.After(shutdownTimeout + 2*time.Second):
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("子进程未在启动后输出 %q；stderr=%s", tc.waitFor, stderr.String())
			}

			start := time.Now()
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("发送 SIGTERM: %v", err)
			}

			waitCh := make(chan error, 1)
			go func() { waitCh <- cmd.Wait() }()

			select {
			case err := <-waitCh:
				elapsed := time.Since(start)
				if tc.expectTimout {
					if err == nil {
						t.Fatalf("阻塞状态下应在超时后以非零码退出，实际退出码 0")
					}
					if elapsed < shutdownTimeout-500*time.Millisecond {
						t.Fatalf("过早退出（%v），看门狗没有真正等待总预算；stderr=%s",
							elapsed, stderr.String())
					}
					if elapsed > shutdownTimeout+2*time.Second {
						t.Fatalf("超时退出耗时 %v，超过 5 秒预算过多；stderr=%s",
							elapsed, stderr.String())
					}
				} else {
					if err != nil {
						t.Fatalf("正常 SIGTERM 应以 0 退出，实际 %v；stderr=%s", err, stderr.String())
					}
					if elapsed > 3*time.Second {
						t.Fatalf("正常退出耗时 %v，过长", elapsed)
					}
				}
			case <-time.After(shutdownTimeout + 3*time.Second):
				_ = cmd.Process.Kill()
				<-waitCh
				t.Fatalf("子进程在 %v 内没有退出；stderr=%s",
					shutdownTimeout+3*time.Second, stderr.String())
			}
		})
	}
}
