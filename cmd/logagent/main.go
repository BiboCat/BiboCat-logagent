// Command logagent 是采集侧的常驻进程入口。
//
// 职责很窄：读配置、装配依赖、处理信号、决定退出码。所有业务逻辑都在
// internal/ 下。main 里不应该出现任何"怎么读日志"的知识。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"

	"logagent/internal/config"
	"logagent/internal/dlq"
	"logagent/internal/durable"
	"logagent/internal/pipeline"
	"logagent/internal/sink"
	sinkfile "logagent/internal/sink/file"
	"logagent/internal/sink/recorder"
	"logagent/internal/sink/stdout"
	"logagent/internal/source"
	"logagent/internal/source/logfile"
	"logagent/internal/source/multiline"
	"logagent/internal/state"
	"logagent/internal/version"
)

// 优雅退出的上限（FR-10 / AC-12）：到点必须退出，不能无限等。
const shutdownTimeout = 5 * time.Second

// 看门狗超时后的退出码。要求只是非零；和永久错误共用 1，
// 具体原因由超时前写到 stderr 的那一行说明。
const exitCodeShutdownTimeout = 1

func main() {
	if err := run(); err != nil {
		slog.Error("exiting with error", "err", err)
		os.Exit(exitCode(err))
	}
}

// exitCode 把错误映射成可被 systemd 消费的语义化退出码。
//
//	0 正常退出（含 SIGTERM/context 取消）
//	1 永久错误（配置、状态、超长行、交接文件丢失、DLQ 写入/fsync 失败等）
//	2 保留语义位；当前版本不再产生：sink 的 Retryable/Backoff 在进程内
//	  重试，不退出进程
//	3 启动时源不存在，交给 systemd 按 StartLimitBurst 退避
//
// 运行中路径消失不会退出：Source 会保留旧 fd 并等待路径重现。
func exitCode(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, context.Canceled) {
		return 0
	}
	if errors.Is(err, source.ErrSourceGone) {
		return 3
	}
	if errors.Is(err, source.ErrLineTooLong) || errors.Is(err, source.ErrHandoffLost) {
		return 1
	}
	var swe *pipeline.SinkWriteError
	if errors.As(err, &swe) {
		if swe.Failure == sink.Permanent {
			return 1
		}
		return 2
	}
	return 1
}

func run() error {
	// SIGUSR1 在启动阶段也要先注册：运维可能在进程刚起来时就发信号，
	// 如果等到 pipeline 装好才 Notify，默认动作会直接把进程终止。
	// channel 缓冲 1，早期到达的信号会在 snapshotLoop 启动后被消费一次。
	snapshotCh := make(chan os.Signal, 1)
	notifySnapshot(snapshotCh)
	defer signal.Stop(snapshotCh)

	var (
		cfgPath = flag.String("config", "/etc/logagent/config.json", "配置文件路径")
		showVer = flag.Bool("version", false, "打印版本后退出")
		check   = flag.Bool("check", false, "只校验配置后退出")
	)
	flag.Parse()

	if *showVer {
		fmt.Printf("logagent %s (state schema v%d)\n", version.Version, version.SchemaVersion)
		return nil
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}

	if *check {
		b, merr := json.MarshalIndent(cfg, "", "  ")
		if merr != nil {
			return merr
		}
		fmt.Printf("配置有效：\n%s\n", b)
		return nil
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	// 自身日志一律写 stderr → 交给 journald。
	// 绝不写到被自己采集的文件里，否则一个解析错误会自激成日志风暴。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 看门狗必须在装配依赖之前就启动：信号可能在启动阶段到达，
	// 而“5 秒总预算”要覆盖整个进程，不只是 p.Run。
	stopWatchdog := startShutdownWatchdog(ctx, shutdownTimeout)
	defer stopWatchdog()

	lock, err := durable.Lock(cfg.StateDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = cfg.Validate(); err != nil {
		return err
	}
	for _, dir := range []string{"handoff", "multiline", "dlq"} {
		if dir == "multiline" && cfg.Sources[0].Multiline == nil {
			continue
		}
		if err = durable.Check(filepath.Join(cfg.StateDir, dir), true); err != nil {
			return err
		}
	}
	for _, path := range cfg.Outputs() {
		if cfg.Sources[0].Multiline == nil && filepath.Dir(path) == filepath.Join(cfg.StateDir, "multiline") {
			continue
		}
		if err = durable.Check(path, false); err != nil {
			return err
		}
	}
	store, err := state.OpenFileStore(cfg.StateDir)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	opts := []logfile.Option{
		logfile.WithLogger(logger),
		logfile.WithSourceCheck(func(path string, fi os.FileInfo) error {
			if e := durable.Verify(lock); e != nil {
				return fmt.Errorf("state lock: %v", e)
			}
			return cfg.CheckSource(path, fi)
		}),
		logfile.WithStateDir(cfg.StateDir),
	}
	if cfg.DrainWindowMS > 0 {
		opts = append(opts, logfile.WithDrainWindow(
			time.Duration(cfg.DrainWindowMS)*time.Millisecond))
	}
	src, err := logfile.New(
		cfg.InstanceID,
		cfg.Sources[0].Path,
		200*time.Millisecond,
		64*1024,
		cfg.MaxLineBytes,
		opts...,
	)
	if err != nil {

		return err
	}

	wrapperOpts := []multiline.Option{
		multiline.WithMaxLineBytes(cfg.MaxLineBytes),
		multiline.WithStateDir(cfg.StateDir),
	}
	mc := cfg.Sources[0].Multiline
	if mc != nil {
		pattern, perr := regexp.Compile(mc.StartPattern)
		if perr != nil {
			_ = src.Close()

			return fmt.Errorf("main: compile multiline.start_pattern: %w", perr)
		}
		wrapperOpts = append(wrapperOpts,
			multiline.WithPattern(pattern),
			multiline.WithTimeout(time.Duration(mc.EffectiveTimeoutMS())*time.Millisecond),
		)
	}
	wrapped, err := multiline.New(src, wrapperOpts...)
	if err != nil {
		_ = src.Close()

		return err
	}

	defer wrapped.Close()
	positions, err := store.Inspect()
	if err != nil {
		return err
	}
	boundary, err := wrapped.Inspect()
	if err != nil {
		return err
	}
	pos := positions[src.ID()]
	if err = src.Inspect(pos.Cursor, pos.Offset, boundary); err != nil {
		return fmt.Errorf("recover %s: %w", src.ID(), err)
	}
	var recorderTail *durable.Tail
	if cfg.Sink.Type == "recorder" {
		if recorderTail, err = recorder.Inspect(filepath.Join(cfg.Sink.Dir, "sink.jsonl")); err != nil {
			return err
		}
	}
	tracker, err := state.New(store)
	if err != nil {
		return err
	}

	// 正式启动在开始采集前创建/校验 <state_dir>/dlq/ 并做可写探针。
	// --check 已经在上面返回，不会走到这里，也不会产生任何文件。
	dlqDir, err := dlq.Prepare(cfg.StateDir)
	if err != nil {
		return err
	}

	// 只有配置了 multiline 才准备/校验边界目录：单行模式不创建、不校验、
	// 不读取旧的边界文件。--check 已在上方返回，不会走到这里。
	if cfg.Sources[0].Multiline != nil {
		if _, err := multiline.Prepare(cfg.StateDir); err != nil {
			return err
		}
	}

	sk, err := openSink(cfg, recorderTail)
	if err != nil {
		return err
	}

	logger.Info("starting",
		"version", version.Version,
		"instance", cfg.InstanceID,
		"sink", sk.Name(),
		"sink_idempotency", sk.Idempotency().String(),
		"source", string(wrapped.ID()),
		"state_dir", cfg.StateDir,
		"dlq_dir", dlqDir,
		"multiline", mc != nil,
	)

	p := pipeline.New(wrapped, sk, tracker, logger)
	dlqWriter := dlq.NewWriter(dlqDir, wrapped.ID())
	p.SetDLQWriter(dlqWriter)

	// DLQ Writer 的关闭纳入同一个 5 秒退出预算（看门狗独立兜底）。
	return runPipeline(ctx, p, sk, snapshotCh, logger, func(context.Context) error {
		return dlqWriter.Close()
	})
}

// runPipeline 是装配完成后的主循环：运行、join 后台循环、关闭 sink。
//
// 它不负责信号注册和看门狗——那是进程入口的职责。这样测试可以
// 直接注入阻塞的 Source/Sink，验证同一段有界退出逻辑。
func runPipeline(
	ctx context.Context,
	p *pipeline.Pipeline,
	sk sink.Sink,
	snapshotCh <-chan os.Signal,
	logger *slog.Logger,
	closers ...func(context.Context) error,
) error {
	// SIGUSR1：输出一行与心跳同格式的即时快照，便于不重启排查。
	snapshotLoop := startSignalLoop(ctx, snapshotCh, func() {
		p.LogStats("sigusr1")
	})

	runErr := p.Run(ctx)

	// Pipeline.Run 自己会 join heartbeat；这里 join SIGUSR1 循环，
	// 然后才可以安全地关闭 sink 与 source。
	snapshotLoop.Stop()

	// 有界时间内关闭 sink（AC-12）。用独立的 context，
	// 因为 ctx 这时已经被信号取消了。总预算由看门狗兜底：
	// 即使 Run 或 Close 不响应 ctx，进程也会在 5 秒时退出。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if cerr := sk.Close(shutdownCtx); cerr != nil && runErr == nil {
		runErr = cerr
	}
	for _, closeFn := range closers {
		if closeFn == nil {
			continue
		}
		if cerr := closeFn(shutdownCtx); cerr != nil && runErr == nil {
			runErr = cerr
		}
	}

	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return runErr
	}

	logger.Info("stopped cleanly")
	return nil
}

// startShutdownWatchdog 启动 SIGTERM 的 5 秒总预算看门狗。
//
// 它只等待 ctx.Done 和定时器，不获取日志锁、sink 锁，也不调用任何
// 业务 goroutine。因此 Source.Next 或 Sink.Write/Close 永久阻塞时，
// 超时仍然会退出；正常路径在预算内结束时调用返回的函数停止它。
func startShutdownWatchdog(ctx context.Context, timeout time.Duration) func() {
	done := make(chan struct{})
	var once sync.Once
	go func() {
		select {
		case <-ctx.Done():
		case <-done:
			return
		}

		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			// 不使用 slog：日志 handler 可能正被业务 goroutine 持有，
			// 或者 stderr 的写入本身被上游卡住。这里只做一次短写并退出。
			fmt.Fprintf(os.Stderr,
				"logagent: shutdown timed out after %s; forcing exit with code %d\n",
				timeout, exitCodeShutdownTimeout)
			os.Exit(exitCodeShutdownTimeout)
		case <-done:
		}
	}()
	return func() { once.Do(func() { close(done) }) }
}

// buildSink 按配置构造下游。
//
// 这里用 switch 而不是插件注册表（决策 D9：编译期插件）。
// 等写到第 3、第 4 个 sink，重复真的出现了再抽——现在抽的是想象出来的共性。
func buildSink(cfg *config.Config) (sink.Sink, error) { return openSink(cfg, nil) }
func openSink(cfg *config.Config, tail *durable.Tail) (sink.Sink, error) {
	switch cfg.Sink.Type {
	case "stdout":
		return stdout.New(os.Stdout), nil

	case "recorder":
		return recorder.OpenInspected(filepath.Join(cfg.Sink.Dir, "sink.jsonl"), tail)

	case "file":
		return sinkfile.New(cfg.Sink.Dir)

	default:
		return nil, fmt.Errorf("main: 未知的 sink 类型 %q", cfg.Sink.Type)
	}
}
