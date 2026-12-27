package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type agentProcess struct {
	cmd *exec.Cmd

	mu   sync.Mutex
	buf  bytes.Buffer
	done chan error
}

func (p *agentProcess) stderrString() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.buf.String()
}

func (p *agentProcess) signalAndWait(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("发送 SIGTERM: %v", err)
	}
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatalf("SIGTERM 后应以 0 退出，实际 %v；stderr=%s", err, p.stderrString())
		}
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("SIGTERM 后未及时退出；stderr=%s", p.stderrString())
	}
}

// startAgent 启动一个正常装配的真实 run()，并等待 "starting" 日志。
func startAgent(t *testing.T, cfgPath string) *agentProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunConfigGateHelper$")
	cmd.Env = append(os.Environ(),
		"LOGAGENT_RUN_HELPER=1",
		"LOGAGENT_RUN_MODE=start",
		"LOGAGENT_RUN_CONFIG="+cfgPath,
	)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("StderrPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动子进程: %v", err)
	}
	p := &agentProcess{cmd: cmd, done: make(chan error, 1)}
	ready := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			p.mu.Lock()
			p.buf.WriteString(line + "\n")
			p.mu.Unlock()
			if strings.Contains(line, "msg=starting") {
				select {
				case <-ready:
				default:
					close(ready)
				}
			}
		}
	}()
	go func() { p.done <- cmd.Wait() }()

	select {
	case <-ready:
		return p
	case err := <-p.done:
		t.Fatalf("agent 启动即退出：%v；stderr=%s", err, p.stderrString())
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		<-p.done
		t.Fatalf("等待 agent starting 超时；stderr=%s", p.stderrString())
	}
	return p
}

func writeMultilineAgentConfig(t *testing.T, stateDir, logPath string, multiline string) string {
	t.Helper()
	multilineField := ""
	if multiline != "" {
		multilineField = `,"multiline":` + multiline
	}
	cfg := `{"instance_id":"web-01","state_dir":"` + filepath.ToSlash(stateDir) +
		`","sources":[{"path":"` + filepath.ToSlash(logPath) + `"` + multilineField +
		`}],"sink":{"type":"stdout"}}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatalf("WriteFile config: %v", err)
	}
	return path
}

func TestSingleLineStartupDoesNotCreateMultilineDir(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("x\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	p := startAgent(t, writeMultilineAgentConfig(t, stateDir, logPath, ""))
	if _, err := os.Lstat(filepath.Join(stateDir, "dlq")); err != nil {
		t.Fatalf("DLQ 目录应在启动时准备好：%v", err)
	}
	if _, err := os.Lstat(filepath.Join(stateDir, "multiline")); !os.IsNotExist(err) {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("单行模式不应创建 multiline 目录，Lstat err=%v", err)
	}
	p.signalAndWait(t)
	if _, err := os.Lstat(filepath.Join(stateDir, "multiline")); !os.IsNotExist(err) {
		t.Fatalf("退出后单行模式仍不应创建 multiline 目录，Lstat err=%v", err)
	}
}

func TestMultilineStartupPreparesDirWithoutBoundaryFile(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("S\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	p := startAgent(t, writeMultilineAgentConfig(t, stateDir, logPath, `{"start_pattern":"^S","timeout_ms":60000}`))
	info, err := os.Lstat(filepath.Join(stateDir, "multiline"))
	if err != nil {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("多行模式应准备 multiline 目录：%v", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("multiline 目录属性错误：%v", info.Mode())
	}
	entries, err := os.ReadDir(filepath.Join(stateDir, "multiline"))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("启动时不应预创建边界文件：%v", entries)
	}
	p.signalAndWait(t)
}

func TestCheckDoesNotCreateStateOrMultilineDir(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("S\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfgPath := writeMultilineAgentConfig(t, stateDir, logPath, `{"start_pattern":"^S"}`)
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunConfigGateHelper$")
	cmd.Env = append(os.Environ(),
		"LOGAGENT_RUN_HELPER=1",
		"LOGAGENT_RUN_MODE=check",
		"LOGAGENT_RUN_CONFIG="+cfgPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("--check 应成功：%v；stderr=%s", err, stderr.String())
	}
	if _, err := os.Lstat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("--check 不应创建 state_dir，Lstat err=%v", err)
	}
}

func TestMultilineRunGroupsRecordsAndPersistsTimeoutBoundary(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	sinkDir := filepath.Join(dir, "sink")
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("S1\n cont\nS2\n tail\n"), 0o600); err != nil {
		t.Fatalf("WriteFile log: %v", err)
	}
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	cfg := `{"instance_id":"web-01","state_dir":"` + filepath.ToSlash(stateDir) +
		`","sources":[{"path":"` + filepath.ToSlash(logPath) + `","multiline":{"start_pattern":"^S","timeout_ms":50}}],"sink":{"type":"file","dir":"` + filepath.ToSlash(sinkDir) + `"}}`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatalf("WriteFile config: %v", err)
	}
	p := startAgent(t, cfgPath)

	var recs []sinkWire
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		recs = readSinkWireRecords(t, sinkDir)
		if len(recs) >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(recs) < 2 {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("真实进程没有输出两条多行记录，已收到 %d 条；stderr=%s", len(recs), p.stderrString())
	}
	recs = readSinkWireRecords(t, sinkDir)
	if len(recs) != 2 || recs[0].Data != "S1\n cont" || recs[1].Data != "S2\n tail" {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("多行分组错误：%+v", recs)
	}
	if recs[0].Offset != 0 || recs[0].Width != 9 || recs[1].Offset != 9 || recs[1].Width != 9 {
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("多行记录位置字段错误：%+v", recs)
	}

	p.signalAndWait(t)

	// 超时结束的批次必须在交付前写入边界文件；启动时不预创建，文件权限 0600。
	multiDir := filepath.Join(stateDir, "multiline")
	entries, err := os.ReadDir(multiDir)
	if err != nil {
		t.Fatalf("ReadDir multiline: %v", err)
	}
	var boundaryFiles []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".json") {
			boundaryFiles = append(boundaryFiles, e.Name())
		}
	}
	if len(boundaryFiles) != 1 {
		t.Fatalf("多行进程应留下一个超时边界文件，实际 %v", boundaryFiles)
	}
	info, err := os.Lstat(filepath.Join(multiDir, boundaryFiles[0]))
	if err != nil {
		t.Fatalf("Lstat boundary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		t.Fatalf("边界文件应为 0600 普通文件：%v", info.Mode())
	}
}

type sinkWire struct {
	Stream  string `json:"stream"`
	Epoch   uint64 `json:"epoch"`
	Offset  uint64 `json:"offset"`
	Length  int    `json:"length"`
	Width   int    `json:"width"`
	Data    string `json:"data"`
	DataB64 string `json:"data_b64"`
}

func readSinkWireRecords(t *testing.T, sinkDir string) []sinkWire {
	t.Helper()
	var files []string
	if err := filepath.WalkDir(sinkDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".json") {
			files = append(files, path)
		}
		return nil
	}); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("WalkDir: %v", err)
	}
	recs := make([]sinkWire, 0, len(files))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("ReadFile sink: %v", err)
		}
		b = bytes.TrimSpace(b)
		var rec sinkWire
		if err := json.Unmarshal(b, &rec); err != nil {
			// 文件 sink 用 rename 原子落盘；几乎不会读到半文件，
			// 但轮询期间刚创建的空文件仍按未完成处理。
			continue
		}
		recs = append(recs, rec)
	}
	// 按 Offset 排序；测试只写两条单流记录。
	for i := 0; i < len(recs); i++ {
		for j := i + 1; j < len(recs); j++ {
			if recs[j].Offset < recs[i].Offset {
				recs[i], recs[j] = recs[j], recs[i]
			}
		}
	}
	return recs
}

func TestInvalidRegexCheckFailsWithCode1AndNoSideEffects(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, []byte("S\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfgPath := writeMultilineAgentConfig(t, stateDir, logPath, `{"start_pattern":"["}`)
	code, stderr := runAgentHelper(t, "check", cfgPath)
	if code != 1 {
		t.Fatalf("非法正则 --check 应以 1 退出，实际 %d；stderr=%s", code, stderr)
	}
	if !strings.Contains(stderr, "start_pattern") {
		t.Fatalf("错误应指向 start_pattern：%s", stderr)
	}
	if _, err := os.Lstat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("--check 失败也不应创建 state_dir，Lstat err=%v", err)
	}
}
