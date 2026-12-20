package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type testConfig struct {
	InstanceID string `json:"instance_id"`
	StateDir   string `json:"state_dir"`
	Sources    []struct {
		Path string `json:"path"`
	} `json:"sources"`
	Sink struct {
		Type string `json:"type"`
	} `json:"sink"`
}

func writeAgentConfig(t *testing.T, stateDir, sourcePath string) string {
	t.Helper()
	cfg := testConfig{InstanceID: "inst", StateDir: stateDir}
	cfg.Sources = append(cfg.Sources, struct {
		Path string `json:"path"`
	}{Path: sourcePath})
	cfg.Sink.Type = "stdout"
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func runAgentHelper(t *testing.T, mode, cfgPath string) (int, string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRunConfigGateHelper$")
	cmd.Env = append(os.Environ(),
		"LOGAGENT_RUN_HELPER=1",
		"LOGAGENT_RUN_MODE="+mode,
		"LOGAGENT_RUN_CONFIG="+cfgPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return 0, stderr.String()
	}
	var ee *exec.ExitError
	if !asExitError(err, &ee) {
		t.Fatalf("运行子进程失败：%v", err)
	}
	return ee.ExitCode(), stderr.String()
}

func asExitError(err error, target **exec.ExitError) bool {
	if e, ok := err.(*exec.ExitError); ok {
		*target = e
		return true
	}
	return false
}

func TestCheckHasNoFilesystemSideEffects(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	sourcePath := filepath.Join(root, "app.log")
	if err := os.WriteFile(sourcePath, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeAgentConfig(t, stateDir, sourcePath)

	code, stderr := runAgentHelper(t, "check", cfgPath)
	if code != 0 {
		t.Fatalf("--check 应以 0 退出，实际 %d；stderr=%s", code, stderr)
	}
	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("--check 不得创建 state_dir：%v", err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "dlq")); !os.IsNotExist(err) {
		t.Fatalf("--check 不得创建 dlq 目录/文件：%v", err)
	}
	if _, err := os.Stat(sourcePath); err != nil {
		t.Fatalf("--check 不得改动源文件：%v", err)
	}
}

func TestStartupDLQPreparationFailureExitCode1(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, stateDir string)
	}{
		{
			name: "dlq is a plain file",
			setup: func(t *testing.T, stateDir string) {
				if err := os.MkdirAll(stateDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(stateDir, "dlq"), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "existing dlq dir has wrong mode",
			setup: func(t *testing.T, stateDir string) {
				dir := filepath.Join(stateDir, "dlq")
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "dlq is a symlink",
			setup: func(t *testing.T, stateDir string) {
				target := filepath.Join(t.TempDir(), "target")
				if err := os.MkdirAll(target, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(target, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(stateDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(stateDir, "dlq")); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			stateDir := filepath.Join(root, "state")
			sourcePath := filepath.Join(root, "app.log")
			if err := os.WriteFile(sourcePath, []byte("a\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			tc.setup(t, stateDir)
			cfgPath := writeAgentConfig(t, stateDir, sourcePath)

			code, stderr := runAgentHelper(t, "start", cfgPath)
			if code != 1 {
				t.Fatalf("DLQ 启动准备失败应以退出码 1 退出，实际 %d；stderr=%s", code, stderr)
			}
			if !strings.Contains(stderr, "dlq") {
				t.Fatalf("错误信息应说明 DLQ 准备失败：%s", stderr)
			}
			if tc.name == "existing dlq dir has wrong mode" {
				fi, err := os.Lstat(filepath.Join(stateDir, "dlq"))
				if err != nil {
					t.Fatal(err)
				}
				if fi.Mode().Perm() != 0o755 {
					t.Fatalf("失败路径不得自动 chmod，实际 mode=%#o", fi.Mode().Perm())
				}
			}
		})
	}
}

func TestStartupPreparesDLQAndSIGTERMExitsZero(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	sourcePath := filepath.Join(root, "app.log")
	if err := os.WriteFile(sourcePath, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeAgentConfig(t, stateDir, sourcePath)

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

	ready := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "msg=starting") {
				close(ready)
				return
			}
		}
	}()
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	select {
	case <-ready:
	case err := <-waitCh:
		t.Fatalf("子进程在进入采集前退出：%v", err)
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-waitCh
		t.Fatal("子进程未进入采集阶段")
	}

	dlqDir := filepath.Join(stateDir, "dlq")
	fi, err := os.Lstat(dlqDir)
	if err != nil {
		_ = cmd.Process.Kill()
		<-waitCh
		t.Fatalf("正式启动应创建 DLQ 目录：%v", err)
	}
	if !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		_ = cmd.Process.Kill()
		<-waitCh
		t.Fatalf("DLQ 目录应为 0700，实际 %v", fi.Mode())
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = cmd.Process.Kill()
		<-waitCh
		t.Fatalf("发送 SIGTERM: %v", err)
	}
	select {
	case err := <-waitCh:
		if err != nil {
			t.Fatalf("SIGTERM 后应以 0 退出，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = cmd.Process.Kill()
		<-waitCh
		t.Fatal("SIGTERM 后未及时退出")
	}
}

func TestCheckIgnoresInvalidDLQAndStillSucceeds(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dlqPath := filepath.Join(stateDir, "dlq")
	if err := os.WriteFile(dlqPath, []byte("not a dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	sourcePath := filepath.Join(root, "app.log")
	if err := os.WriteFile(sourcePath, []byte("a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeAgentConfig(t, stateDir, sourcePath)

	code, stderr := runAgentHelper(t, "check", cfgPath)
	if code != 0 {
		t.Fatalf("--check 只校验配置，不应触碰 DLQ：exit=%d stderr=%s", code, stderr)
	}
	fi, err := os.Lstat(dlqPath)
	if err != nil {
		t.Fatalf("--check 不得删除/替换已有路径：%v", err)
	}
	if fi.IsDir() {
		t.Fatal("--check 不得把普通文件变成目录")
	}
	if data, err := os.ReadFile(dlqPath); err != nil || string(data) != "not a dir" {
		t.Fatalf("--check 不得改写文件：%q err=%v", data, err)
	}
}
