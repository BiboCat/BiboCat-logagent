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
	"syscall"
	"time"

	"logagent/internal/config"
	"logagent/internal/pipeline"
	"logagent/internal/sink"
	sinkfile "logagent/internal/sink/file"
	"logagent/internal/sink/recorder"
	"logagent/internal/sink/stdout"
	"logagent/internal/source/logfile"
	"logagent/internal/state"
	"logagent/internal/version"
)

// 优雅退出的上限（NFR-10 / AC-12）：到点必须退出，不能无限等。
const shutdownTimeout = 5 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("exiting with error", "err", err)
		os.Exit(1)
	}
}

func run() error {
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

	// v0 刻意只支持单源单流（见 docs/architecture.md §6）。
	// 并发是 v1 的事，而它恰好是最容易翻车的地方——
	// 先把状态机在零并发下跑对，再加并发。
	if len(cfg.Sources) != 1 {
		return fmt.Errorf("main: v0 只支持 1 个源，当前配置有 %d 个", len(cfg.Sources))
	}

	store, err := state.OpenFileStore(cfg.StateDir)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	tracker, err := state.New(store)
	if err != nil {
		return err
	}

	sk, err := buildSink(cfg)
	if err != nil {
		return err
	}

	src, err := logfile.New(
		cfg.InstanceID,
		cfg.Sources[0].Path,
		200*time.Millisecond,
		64*1024,
		cfg.MaxLineBytes,
	)
	if err != nil {
		_ = sk.Close(context.Background())
		return err
	}
	defer func() { _ = src.Close() }()

	logger.Info("starting",
		"version", version.Version,
		"instance", cfg.InstanceID,
		"sink", sk.Name(),
		"sink_idempotency", sk.Idempotency().String(),
		"source", string(src.ID()),
		"state_dir", cfg.StateDir,
	)

	p := pipeline.New(src, sk, tracker, logger)
	runErr := p.Run(ctx)

	// 有界时间内关闭 sink（AC-12）。用独立的 context，
	// 因为 ctx 这时已经被信号取消了。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if cerr := sk.Close(shutdownCtx); cerr != nil && runErr == nil {
		runErr = cerr
	}

	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return runErr
	}

	logger.Info("stopped cleanly")
	return nil
}

// buildSink 按配置构造下游。
//
// 这里用 switch 而不是插件注册表（决策 D9：编译期插件）。
// 等写到第 3、第 4 个 sink，重复真的出现了再抽——现在抽的是想象出来的共性。
func buildSink(cfg *config.Config) (sink.Sink, error) {
	switch cfg.Sink.Type {
	case "stdout":
		return stdout.New(os.Stdout), nil

	case "recorder":
		return recorder.New(filepath.Join(cfg.Sink.Dir, "sink.jsonl"))

	case "file":
		return sinkfile.New(cfg.Sink.Dir)

	default:
		return nil, fmt.Errorf("main: 未知的 sink 类型 %q", cfg.Sink.Type)
	}
}
