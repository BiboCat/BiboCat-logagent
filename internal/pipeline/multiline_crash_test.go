package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"logagent/internal/sink"
	"logagent/internal/sink/recorder"
	"logagent/internal/source/logfile"
	"logagent/internal/source/multiline"
	"logagent/internal/state"
)

// TestMultilineCrashHelper 是 H13 的子进程入口。它使用真实 state、真实
// 文件源、真实超时边界文件和真实 recorder sink。
func TestMultilineCrashHelper(t *testing.T) {
	if os.Getenv("PIPELINE_ML_HELPER") == "" {
		return
	}
	stateDir := os.Getenv("PIPELINE_ML_STATE")
	path := os.Getenv("PIPELINE_ML_PATH")
	sinkLog := os.Getenv("PIPELINE_ML_SINK")
	mode := os.Getenv("PIPELINE_ML_MODE")
	marker := os.Getenv("PIPELINE_ML_MARKER")

	if _, err := multiline.Prepare(stateDir); err != nil {
		fmt.Fprintln(os.Stderr, "multiline.Prepare:", err)
		os.Exit(1)
	}
	src, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		fmt.Fprintln(os.Stderr, "logfile.New:", err)
		os.Exit(1)
	}
	wrapped, err := multiline.New(src,
		multiline.WithStateDir(stateDir),
		multiline.WithPattern(regexp.MustCompile(`^S`)),
		multiline.WithTimeout(50*time.Millisecond),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "multiline.New:", err)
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
	sk, err := recorder.New(sinkLog)
	if err != nil {
		fmt.Fprintln(os.Stderr, "recorder.New:", err)
		os.Exit(1)
	}
	p := New(wrapped, sk, tr, testLogger())
	switch mode {
	case "block-after-sink":
		p.testAfterSinkWrite = func() { pipelineCrashMarker(marker) }
	case "block-after-ack":
		p.testAfterAck = func() { pipelineCrashMarker(marker) }
	}
	if err := p.Run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Run:", err)
		os.Exit(1)
	}
}

func startMultilineChild(t *testing.T, stateDir, path, sinkLog, mode, marker string) (*exec.Cmd, *syncBuffer) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMultilineCrashHelper$")
	var stderr syncBuffer
	cmd.Env = append(os.Environ(),
		"PIPELINE_ML_HELPER=1",
		"PIPELINE_ML_STATE="+stateDir,
		"PIPELINE_ML_PATH="+path,
		"PIPELINE_ML_SINK="+sinkLog,
		"PIPELINE_ML_MODE="+mode,
		"PIPELINE_ML_MARKER="+marker,
	)
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动 multiline crash 子进程: %v", err)
	}
	return cmd, &stderr
}

func waitMarker(t *testing.T, cmd *exec.Cmd, stderr *syncBuffer, marker string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			return
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("子进程未到达 marker %s；stderr=%s", marker, stderr.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func killMultilineChild(t *testing.T, cmd *exec.Cmd, stderr *syncBuffer) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	_ = cmd.Wait()
}

// H13：超时边界已 fsync、记录已写入真实 sink 但尚未 ack 时 kill -9，
// 重启后按边界切分，不把迟到续行并入上一条，同一切分的字段保持稳定。
func TestMultilineTimeoutBoundaryCrashH13(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	sinkLog := filepath.Join(dir, "sink.jsonl")
	marker := filepath.Join(dir, "marker")
	if err := os.WriteFile(path, []byte("S1\n cont\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cmd, stderr := startMultilineChild(t, stateDir, path, sinkLog, "block-after-sink", marker)
	waitMarker(t, cmd, stderr, marker)
	killMultilineChild(t, cmd, stderr)

	// 崩溃后写入迟到续行；此时 state 没有 ack，但边界已在崩溃前落盘。
	if err := appendFile(path, "late\n"); err != nil {
		t.Fatalf("append late: %v", err)
	}
	boundaryFiles, err := filepath.Glob(filepath.Join(stateDir, "multiline", "*.json"))
	if err != nil || len(boundaryFiles) != 1 {
		t.Fatalf("崩溃前应有一个超时边界文件，got %v err=%v", boundaryFiles, err)
	}
	pre := readSinkRecords(t, sinkLog)
	if len(pre) != 1 || pre[0].Data != "S1\n cont" {
		t.Fatalf("崩溃前 sink 应有 S1+cont，实际 %+v", pre)
	}

	// 重启：从最后确认位置（空）重放，但必须使用已保存边界切分。
	// 子进程在 ack 之后写 marker 并阻塞；父进程看到 marker 再 kill，
	// 这样既验证了恢复后的 ack，也避免并发读正在追加的 state.log。
	marker2 := filepath.Join(dir, "marker2")
	cmd2, stderr2 := startMultilineChild(t, stateDir, path, sinkLog, "block-after-ack", marker2)
	waitMarker(t, cmd2, stderr2, marker2)
	killMultilineChild(t, cmd2, stderr2)

	positions := statePositions(t, stateDir)
	if len(positions) != 1 {
		t.Fatalf("恢复后应有 1 个流进度，实际 %+v", positions)
	}
	for _, pos := range positions {
		if pos.Offset != 14 {
			t.Fatalf("恢复后 ack offset = %d，期望 14", pos.Offset)
		}
	}

	records := readSinkRecords(t, sinkLog)
	var first, late, merged int
	for _, r := range records {
		switch r.Data {
		case "S1\n cont":
			first++
			if r.Offset != 0 || r.Width != 9 || r.Length != 8 {
				t.Fatalf("S1+cont 字段在重放中改变：%+v", r)
			}
		case "late":
			late++
			if r.Offset != 9 || r.Width != 5 || r.Length != 4 {
				t.Fatalf("late 应为独立新记录，实际 %+v", r)
			}
		case "S1\n cont\nlate":
			merged++
		}
	}
	if first < 1 || late != 1 {
		t.Fatalf("重启后应同时有 S1+cont 与 late，实际 %+v", records)
	}
	if merged != 0 {
		t.Fatalf("迟到续行被错误并入上一条：%+v", records)
	}
	if pre[0].Epoch != records[0].Epoch || pre[0].Stream != records[0].Stream {
		t.Fatalf("重放的记录身份字段改变：pre=%+v post=%+v", pre[0], records[0])
	}
}

func readSinkRecords(t *testing.T, path string) []sink.WireRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile sink: %v", err)
	}
	var out []sink.WireRecord
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var wr sink.WireRecord
		if err := json.Unmarshal([]byte(line), &wr); err != nil {
			t.Fatalf("sink 行不是合法 WireRecord：%v；%q", err, line)
		}
		out = append(out, wr)
	}
	return out
}

func appendFile(path, content string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(content)
	return err
}
