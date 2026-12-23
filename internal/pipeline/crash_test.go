package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
	"logagent/internal/source/logfile"
	"logagent/internal/source/multiline"
	"logagent/internal/state"
)

func pipelineCrashMarker(path string) {
	f, err := os.Create(path)
	if err != nil {
		os.Exit(2)
	}
	if _, err := f.WriteString("ready\n"); err != nil {
		os.Exit(2)
	}
	if err := f.Sync(); err != nil {
		os.Exit(2)
	}
	_ = f.Close()
	select {}
}

// TestPipelineCrashHelper 是 H4/H5 的 SIGKILL 子进程入口。
func TestPipelineCrashHelper(t *testing.T) {
	if os.Getenv("PIPELINE_CRASH_HELPER") == "" {
		return
	}
	stateDir := os.Getenv("PIPELINE_CRASH_STATE")
	path := os.Getenv("PIPELINE_CRASH_PATH")
	hook := os.Getenv("PIPELINE_CRASH_HOOK")
	marker := os.Getenv("PIPELINE_CRASH_MARKER")
	chunk := 1024
	if v := os.Getenv("PIPELINE_CRASH_CHUNK"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			chunk = n
		}
	}

	src, err := logfile.New("inst", path, 5*time.Millisecond, chunk, 1<<20,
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
	wrapped, werr := multiline.New(src)
	if werr != nil {
		fmt.Fprintln(os.Stderr, "multiline.New:", werr)
		os.Exit(1)
	}
	p := New(wrapped, newFakeSink(), tr, testLogger())
	block := func() { pipelineCrashMarker(marker) }
	var count atomic.Int32
	switch hook {
	case "after_start_epoch":
		p.testAfterStartEpoch = block
	case "after_reset_to":
		p.testAfterResetTo = block
	case "after_ack":
		p.testAfterAck = func() {
			if count.Add(1) == 1 {
				block()
			}
		}
	case "after_start_epoch_2":
		p.testAfterStartEpoch = func() {
			if count.Add(1) == 2 {
				block()
			}
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown hook", hook)
		os.Exit(2)
	}
	if err := p.Run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Run:", err)
		os.Exit(1)
	}
}

// wrapForPipeline 让文件源经单行包装器进入 Pipeline，和生产装配一致。
func wrapForPipeline(t *testing.T, src *logfile.Source) *multiline.Wrapper {
	t.Helper()
	w, err := multiline.New(src)
	if err != nil {
		t.Fatalf("multiline.New: %v", err)
	}
	return w
}

func setupPipelineCrash(t *testing.T) (stateDir, path, stream string, cA source.Cursor) {
	t.Helper()
	dir := t.TempDir()
	stateDir = filepath.Join(dir, "state")
	path = filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("a1\n"), 0o600); err != nil {
		t.Fatalf("write A: %v", err)
	}

	src, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New source: %v", err)
	}
	if err := src.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	data, cur, err := src.Next(context.Background())
	if err != nil || string(data) != "a1\n" {
		t.Fatalf("read A: data=%q err=%v", data, err)
	}
	cA = cur
	stream = string(src.ID())
	_ = src.Close()
	persistACursor(t, stateDir, stream, cA)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	if err := os.WriteFile(path, []byte("b1\n"), 0o600); err != nil {
		t.Fatalf("write B: %v", err)
	}
	return stateDir, path, stream, cA
}

func persistACursor(t *testing.T, stateDir, stream string, cA source.Cursor) {
	t.Helper()
	store, err := state.OpenFileStore(stateDir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	tr, err := state.New(store)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	if err := tr.Acknowledge(context.Background(), state.Batch{
		Stream: record.StreamID(stream), Epoch: 0, From: "", To: cA, Offset: 3,
	}); err != nil {
		t.Fatalf("persist A cursor: %v", err)
	}
	_ = tr.Close()
}

// setupPipelineCrashPending 准备 A 已确认、B（及可选 C）已在交接日志里的场景。
func setupPipelineCrashPending(t *testing.T, bContent string, includeC bool) (stateDir, path, stream string, cA source.Cursor) {
	t.Helper()
	dir := t.TempDir()
	stateDir = filepath.Join(dir, "state")
	path = filepath.Join(dir, "app.log")
	if err := os.WriteFile(path, []byte("a1\n"), 0o600); err != nil {
		t.Fatalf("write A: %v", err)
	}
	src, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New source: %v", err)
	}
	if err := src.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, cur, err := src.Next(context.Background()); err != nil {
		t.Fatalf("read A: %v", err)
	} else {
		cA = cur
	}
	stream = string(src.ID())
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	if err := os.WriteFile(path, []byte(bContent), 0o600); err != nil {
		t.Fatalf("write B: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := src.Next(ctx); !errors.Is(err, source.ErrReset) {
		t.Fatalf("等待 A 排空并 pin B: %v", err)
	}
	if includeC {
		if err := os.Rename(path, path+".2"); err != nil {
			t.Fatalf("rename B: %v", err)
		}
		if err := os.WriteFile(path, []byte("c1\n"), 0o600); err != nil {
			t.Fatalf("write C: %v", err)
		}
		if _, _, err := src.Next(ctx); err != nil {
			t.Fatalf("pin C: %v", err)
		}
	}
	_ = src.Close()
	persistACursor(t, stateDir, stream, cA)
	return stateDir, path, stream, cA
}

func runPipelineCrash(t *testing.T, stateDir, path, hook, marker string, chunk int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPipelineCrashHelper$")
	env := []string{
		"PIPELINE_CRASH_HELPER=1",
		"PIPELINE_CRASH_STATE=" + stateDir,
		"PIPELINE_CRASH_PATH=" + path,
		"PIPELINE_CRASH_HOOK=" + hook,
		"PIPELINE_CRASH_MARKER=" + marker,
	}
	if chunk > 0 {
		env = append(env, "PIPELINE_CRASH_CHUNK="+strconv.Itoa(chunk))
	}
	cmd.Env = append(os.Environ(), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动 crash 子进程: %v", err)
	}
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

func persistedCursor(t *testing.T, stateDir, stream string) state.Position {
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
	pos, ok := tr.Position(record.StreamID(stream))
	if !ok {
		t.Fatalf("state 中没有流 %s 的位置", stream)
	}
	return pos
}

func TestCrashAfterStartEpochBeforeResetToRecoversB(t *testing.T) {
	for _, hook := range []string{"after_start_epoch", "after_reset_to"} {
		t.Run(hook, func(t *testing.T) {
			stateDir, path, stream, cA := setupPipelineCrash(t)
			marker := filepath.Join(t.TempDir(), "marker")
			runPipelineCrash(t, stateDir, path, hook, marker, 0)

			pos := persistedCursor(t, stateDir, stream)
			switch hook {
			case "after_start_epoch":
				if pos.Cursor != cA {
					t.Fatalf("H4 崩溃时 state 应仍是旧 cursor，实际 %q", pos.Cursor)
				}
			case "after_reset_to":
				if pos.Cursor == cA || pos.Cursor == "" {
					t.Fatalf("H5 崩溃时 state 应已写入新 epoch 的非空 cursor，实际 %q", pos.Cursor)
				}
			}

			src, err := logfile.New("inst", path, 5*time.Millisecond, 1024, 1<<20,
				logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
			if err != nil {
				t.Fatalf("New source: %v", err)
			}
			store, err := state.OpenFileStore(stateDir)
			if err != nil {
				t.Fatalf("OpenFileStore: %v", err)
			}
			tr, err := state.New(store)
			if err != nil {
				t.Fatalf("state.New: %v", err)
			}
			defer tr.Close()

			snk := newFakeSink()
			p := New(wrapForPipeline(t, src), snk, tr, testLogger())
			p.resumeRetryInterval = time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := runInBackground(t, p, ctx)

			gotB := false
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) && !gotB {
				select {
				case batch := <-snk.written:
					for _, r := range batch {
						if string(r.Data) == "b1" {
							gotB = true
						}
					}
				case <-time.After(20 * time.Millisecond):
				}
			}
			if !gotB {
				cancel()
				<-done
				t.Fatalf("恢复后没有交付 B；hook=%s", hook)
			}
			// 等 ack 落盘后再取消，确认不是只写到了 sink。
			waitDeadline := time.Now().Add(time.Second)
			for time.Now().Before(waitDeadline) {
				if cur, ok := tr.Position(record.StreamID(stream)); ok && cur.Cursor != pos.Cursor {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("Run recovery: %v", err)
			}
		})
	}
}

// recoverPipeline 用同一 state_dir 重启 Pipeline，等待 want 记录送达。
func recoverPipeline(t *testing.T, stateDir, path, stream, want string, chunk int) []string {
	t.Helper()
	posBefore := persistedCursor(t, stateDir, stream)
	src, err := logfile.New("inst", path, 5*time.Millisecond, chunk, 1<<20,
		logfile.WithStateDir(stateDir), logfile.WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New source: %v", err)
	}
	store, err := state.OpenFileStore(stateDir)
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	tr, err := state.New(store)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	defer tr.Close()

	snk := newFakeSink()
	p := New(wrapForPipeline(t, src), snk, tr, testLogger())
	p.resumeRetryInterval = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runInBackground(t, p, ctx)

	var got []string
	found := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !found {
		select {
		case batch := <-snk.written:
			for _, r := range batch {
				got = append(got, string(r.Data))
				if string(r.Data) == want {
					found = true
				}
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !found {
		cancel()
		<-done
		t.Fatalf("恢复后没有交付 %q，已收到 %v", want, got)
	}
	waitDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		if cur, ok := tr.Position(record.StreamID(stream)); ok && cur.Cursor != posBefore.Cursor {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run recovery: %v", err)
	}
	return got
}

func TestCrashAfterBAckBeforeFullBatch(t *testing.T) {
	stateDir, path, stream, cA := setupPipelineCrashPending(t, "b1\nb2\n", false)
	marker := filepath.Join(t.TempDir(), "marker")
	runPipelineCrash(t, stateDir, path, "after_ack", marker, 3)

	pos := persistedCursor(t, stateDir, stream)
	if pos.Cursor == cA {
		t.Fatal("H6 崩溃前 B 第一条应已 ack 并落盘")
	}
	got := recoverPipeline(t, stateDir, path, stream, "b2", 3)
	for _, g := range got {
		if g == "b1" {
			t.Fatalf("H6 重启后不应重读已 ack 的 b1：%v", got)
		}
	}
}

func TestCrashAfterBReadBeforeSwitchC(t *testing.T) {
	stateDir, path, stream, cA := setupPipelineCrashPending(t, "b1\n", true)
	marker := filepath.Join(t.TempDir(), "marker")
	runPipelineCrash(t, stateDir, path, "after_ack", marker, 0)
	if pos := persistedCursor(t, stateDir, stream); pos.Cursor == cA {
		t.Fatal("H7 崩溃前 B 应已 ack")
	}
	got := recoverPipeline(t, stateDir, path, stream, "c1", 0)
	for _, g := range got {
		if g == "b1" {
			t.Fatalf("H7 重启后不应重读已 ack 的 b1：%v", got)
		}
	}
}

func TestCrashAfterCStartEpochBeforeResetTo(t *testing.T) {
	stateDir, path, stream, cA := setupPipelineCrashPending(t, "b1\n", true)
	marker := filepath.Join(t.TempDir(), "marker")
	runPipelineCrash(t, stateDir, path, "after_start_epoch_2", marker, 0)
	if pos := persistedCursor(t, stateDir, stream); pos.Cursor == cA {
		t.Fatal("H8 崩溃前 B 应已 ack，state 应指向 B 末尾")
	}
	got := recoverPipeline(t, stateDir, path, stream, "c1", 0)
	for _, g := range got {
		if g == "b1" {
			t.Fatalf("H8 重启后不应重读已 ack 的 b1：%v", got)
		}
	}
}
