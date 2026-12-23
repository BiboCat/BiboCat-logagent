package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logagent/internal/dlq"
	"logagent/internal/record"
	"logagent/internal/sink"
	"logagent/internal/sink/recorder"
	"logagent/internal/source/logfile"
	"logagent/internal/source/multiline"
	"logagent/internal/state"
)

// permanentCrashSink 对任何批次都报告永久失败，供 H11 使用。
type permanentCrashSink struct{}

func (permanentCrashSink) Name() string                  { return "permanent-crash" }
func (permanentCrashSink) Idempotency() sink.Idempotency { return sink.None }
func (permanentCrashSink) Close(context.Context) error   { return nil }
func (permanentCrashSink) Write(ctx context.Context, batch []record.Record) error {
	if len(batch) == 0 {
		return errors.New("empty batch")
	}
	return &sink.RecordError{
		Op: "permanent-crash", Failure: sink.Permanent, HasIndex: true, Index: 0,
		Err: errors.New("permanent test record"),
	}
}

// TestDeliveryCrashHelper 是 H11/H12 的 SIGKILL 子进程入口。
// 它使用真实落盘的 state、DLQ 目录和 logfile 源；hook 只存在于测试代码中。
func TestDeliveryCrashHelper(t *testing.T) {
	if os.Getenv("PIPELINE_DELIVERY_HELPER") == "" {
		return
	}
	stateDir := os.Getenv("PIPELINE_DELIVERY_STATE")
	path := os.Getenv("PIPELINE_DELIVERY_PATH")
	hook := os.Getenv("PIPELINE_DELIVERY_HOOK")
	marker := os.Getenv("PIPELINE_DELIVERY_MARKER")
	mode := os.Getenv("PIPELINE_DELIVERY_SINK_MODE")
	sinkLog := os.Getenv("PIPELINE_DELIVERY_SINK_LOG")

	src, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		fmt.Fprintln(os.Stderr, "New source:", err)
		os.Exit(1)
	}
	store, err := state.OpenFileStore(stateDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "OpenFileStore:", err)
		os.Exit(1)
	}
	tr, err := state.New(store)
	if err != nil {
		fmt.Fprintln(os.Stderr, "state.New:", err)
		os.Exit(1)
	}
	dlqDir, err := dlq.Prepare(stateDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dlq.Prepare:", err)
		os.Exit(1)
	}

	var sk sink.Sink
	switch mode {
	case "permanent":
		sk = permanentCrashSink{}
	case "append":
		sk, err = recorder.New(sinkLog)
		if err != nil {
			fmt.Fprintln(os.Stderr, "recorder.New:", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown sink mode", mode)
		os.Exit(2)
	}

	wrapped, werr := multiline.New(src)
	if werr != nil {
		fmt.Fprintln(os.Stderr, "multiline.New:", werr)
		os.Exit(1)
	}
	p := New(wrapped, sk, tr, testLogger())
	p.SetDLQWriter(dlq.NewWriter(dlqDir, wrapped.ID()))

	block := func() { pipelineCrashMarker(marker) }
	switch hook {
	case "after_sink_write":
		p.testAfterSinkWrite = block
	case "after_dlq_write":
		p.testAfterDLQWrite = block
	case "after_ack_exit":
		p.testAfterAck = func() { os.Exit(0) }
	default:
		fmt.Fprintln(os.Stderr, "unknown hook", hook)
		os.Exit(2)
	}
	if err := p.Run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Run:", err)
		os.Exit(1)
	}
}

func setupDeliveryCrash(t *testing.T, content string) (stateDir, path, sinkLog, marker string) {
	t.Helper()
	dir := t.TempDir()
	stateDir = filepath.Join(dir, "state")
	path = filepath.Join(dir, "app.log")
	sinkLog = filepath.Join(dir, "sink.jsonl")
	marker = filepath.Join(dir, "marker")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write log: %v", err)
	}
	return stateDir, path, sinkLog, marker
}

func deliveryCrashEnv(stateDir, path, hook, marker, mode, sinkLog string) []string {
	return []string{
		"PIPELINE_DELIVERY_HELPER=1",
		"PIPELINE_DELIVERY_STATE=" + stateDir,
		"PIPELINE_DELIVERY_PATH=" + path,
		"PIPELINE_DELIVERY_HOOK=" + hook,
		"PIPELINE_DELIVERY_MARKER=" + marker,
		"PIPELINE_DELIVERY_SINK_MODE=" + mode,
		"PIPELINE_DELIVERY_SINK_LOG=" + sinkLog,
	}
}

func startDeliveryChild(t *testing.T, env []string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDeliveryCrashHelper$")
	cmd.Env = append(os.Environ(), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动 crash 子进程: %v", err)
	}
	return cmd, &stderr
}

func killAtMarker(t *testing.T, cmd *exec.Cmd, stderr *bytes.Buffer, marker, hook string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("子进程未到达 hook %s；stderr=%s", hook, stderr.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	_ = cmd.Wait()
}

func runDeliveryChildToAck(t *testing.T, env []string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDeliveryCrashHelper$")
	cmd.Env = append(os.Environ(), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("恢复子进程应完成处理后退出 0：%v；stderr=%s", err, stderr.String())
	}
}

func statePositions(t *testing.T, stateDir string) map[record.StreamID]state.Position {
	t.Helper()
	store, err := state.OpenFileStore(stateDir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	tr, err := state.New(store)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	defer tr.Close()
	return tr.Snapshot()
}

func readJSONLines(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile %s: %v", path, err)
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("非法 JSON 行 %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestH11CrashAfterDLQFsyncBeforeAck(t *testing.T) {
	stateDir, path, sinkLog, marker := setupDeliveryCrash(t, "bad\n")
	env := deliveryCrashEnv(stateDir, path, "after_dlq_write", marker, "permanent", sinkLog)

	cmd, stderr := startDeliveryChild(t, env)
	killAtMarker(t, cmd, stderr, marker, "after_dlq_write")

	// 崩溃时必须还没有 ack：state 中不应有确认水位。
	if pos := statePositions(t, stateDir); len(pos) != 0 {
		t.Fatalf("H11 崩溃前不应 ack，实际 state=%+v", pos)
	}

	// 用同一个 state_dir + 真实 DLQ 重启，处理原记录后正常 ack 退出。
	restartEnv := deliveryCrashEnv(stateDir, path, "after_ack_exit", marker, "permanent", sinkLog)
	runDeliveryChildToAck(t, restartEnv)

	pos := statePositions(t, stateDir)
	if len(pos) != 1 {
		t.Fatalf("重启后应有一个流的确认水位，实际 %+v", pos)
	}
	for _, p := range pos {
		if p.Offset == 0 || p.Cursor == "" {
			t.Fatalf("重启后确认水位未推进：%+v", p)
		}
	}

	matches, err := filepath.Glob(filepath.Join(stateDir, "dlq", "*.jsonl"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("应有一个流的 DLQ 文件，实际 %v（err=%v）", matches, err)
	}
	lines := readJSONLines(t, matches[0])
	if len(lines) < 2 {
		t.Fatalf("H11 重启后 DLQ 应至少包含原记录两次（允许重复），实际 %d 行", len(lines))
	}
	firstKey, _ := lines[0]["key"].(string)
	if firstKey == "" {
		t.Fatalf("DLQ 行缺少 key：%+v", lines[0])
	}
	for _, line := range lines {
		if line["v"].(float64) != float64(dlq.FormatVersion) {
			t.Fatalf("DLQ 版本错误：%+v", line)
		}
		if line["key"] != firstKey {
			t.Fatalf("同一条记录的幂等键必须一致：%v vs %v", line["key"], firstKey)
		}
		if line["failure"] != "permanent" {
			t.Fatalf("DLQ failure 字段错误：%+v", line)
		}
	}
}

func TestH12CrashAfterSinkSuccessBeforeAck(t *testing.T) {
	stateDir, path, sinkLog, marker := setupDeliveryCrash(t, "ok\n")
	env := deliveryCrashEnv(stateDir, path, "after_sink_write", marker, "append", sinkLog)

	cmd, stderr := startDeliveryChild(t, env)
	killAtMarker(t, cmd, stderr, marker, "after_sink_write")

	if pos := statePositions(t, stateDir); len(pos) != 0 {
		t.Fatalf("H12 崩溃前不应 ack，实际 state=%+v", pos)
	}

	restartEnv := deliveryCrashEnv(stateDir, path, "after_ack_exit", marker, "append", sinkLog)
	runDeliveryChildToAck(t, restartEnv)

	pos := statePositions(t, stateDir)
	if len(pos) != 1 {
		t.Fatalf("重启后应有一个流的确认水位，实际 %+v", pos)
	}
	for _, p := range pos {
		if p.Offset == 0 || p.Cursor == "" {
			t.Fatalf("重启后确认水位未推进：%+v", p)
		}
	}

	data, err := os.ReadFile(sinkLog)
	if err != nil {
		t.Fatalf("读取 sink 记录: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		t.Fatalf("H12 重启后应重发同一批，sink 中至少两份（不丢），实际 %d 行：%s", len(lines), data)
	}
	keys := map[string]bool{}
	for _, line := range lines {
		var wr sink.WireRecord
		if err := json.Unmarshal([]byte(line), &wr); err != nil {
			t.Fatalf("sink 行不是合法 WireRecord：%v；%q", err, line)
		}
		if wr.Data != "ok" {
			t.Fatalf("sink 记录内容错误：%+v", wr)
		}
		keys[record.Key{Stream: wr.Stream, Epoch: wr.Epoch, Offset: wr.Offset, Length: wr.Length}.ID()] = true
	}
	if len(keys) != 1 {
		t.Fatalf("同一记录重发必须使用同一幂等键，实际 %v", keys)
	}
}
