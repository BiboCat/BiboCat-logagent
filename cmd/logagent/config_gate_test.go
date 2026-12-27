package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestRunConfigGateHelper 在子进程里调用真正的 run()，用于验证
// --check 与正常启动走的是同一套配置能力校验。
func TestRunConfigGateHelper(t *testing.T) {
	if os.Getenv("LOGAGENT_RUN_HELPER") == "" {
		return
	}
	cfg := os.Getenv("LOGAGENT_RUN_CONFIG")
	switch os.Getenv("LOGAGENT_RUN_MODE") {
	case "check":
		os.Args = []string{os.Args[0], "-check", "-config", cfg}
	case "start":
		os.Args = []string{os.Args[0], "-config", cfg}
	default:
		os.Exit(2)
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitCode(err))
	}
	os.Exit(0)
}

// TestMultiSourceCheckMatchesStartup 锁定：
// 多源配置下 --check 与正常启动必须给出相同的失败结果，不能出现
// “检查通过、启动拒绝”。
func TestMultiSourceCheckMatchesStartup(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "config.json")
	content := `{"instance_id":"web-01","state_dir":"` + filepath.ToSlash(filepath.Join(t.TempDir(), "state")) +
		`","sources":[{"path":"/a.log"},{"path":"/b.log"}],"sink":{"type":"stdout"}}`
	if err := os.WriteFile(cfg, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	runMode := func(mode string) (int, string) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestRunConfigGateHelper$")
		cmd.Env = append(os.Environ(),
			"LOGAGENT_RUN_HELPER=1",
			"LOGAGENT_RUN_MODE="+mode,
			"LOGAGENT_RUN_CONFIG="+cfg,
		)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return 0, stderr.String()
		}
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("运行子进程失败：%v", err)
		}
		return ee.ExitCode(), stderr.String()
	}

	checkCode, checkErr := runMode("check")
	startCode, startErr := runMode("start")

	if checkCode == 0 || startCode == 0 {
		t.Fatalf("多源配置下两者都应失败：check=%d start=%d", checkCode, startCode)
	}
	if checkCode != startCode {
		t.Fatalf("--check 与启动退出码不一致：check=%d start=%d", checkCode, startCode)
	}
	for name, msg := range map[string]string{"check": checkErr, "start": startErr} {
		if !strings.Contains(msg, "config: invalid") || !strings.Contains(msg, "sources") {
			t.Fatalf("%s 的错误应指向 sources 字段的 ErrInvalid，实际：%s", name, msg)
		}
	}
}
