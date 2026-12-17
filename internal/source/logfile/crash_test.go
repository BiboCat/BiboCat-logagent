package logfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logagent/internal/record"
	"logagent/internal/source"
)

func crashMarker(path string) {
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

// TestSourceCrashHelper 是被父测试用 SIGKILL 打断的子进程入口。
func TestSourceCrashHelper(t *testing.T) {
	if os.Getenv("LOGFILE_CRASH_HELPER") == "" {
		return
	}
	stateDir := os.Getenv("LOGFILE_CRASH_STATE")
	path := os.Getenv("LOGFILE_CRASH_PATH")
	cursor := os.Getenv("LOGFILE_CRASH_CURSOR")
	hook := os.Getenv("LOGFILE_CRASH_HOOK")
	marker := os.Getenv("LOGFILE_CRASH_MARKER")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
	if err != nil {
		fmt.Fprintln(os.Stderr, "New:", err)
		os.Exit(1)
	}
	block := func() { crashMarker(marker) }
	switch hook {
	case "before_handoff":
		s.testBeforeHandoffPersist = block
	case "after_handoff":
		s.testAfterHandoffPersist = block
	case "after_pin":
		s.testAfterPin = block
	default:
		fmt.Fprintln(os.Stderr, "unknown hook", hook)
		os.Exit(2)
	}
	if err := s.Resume(source.Cursor(cursor)); err != nil {
		fmt.Fprintln(os.Stderr, "Resume:", err)
		os.Exit(1)
	}
	for {
		_, _, err := s.Next(context.Background())
		if err != nil {
			fmt.Fprintln(os.Stderr, "Next:", err)
			os.Exit(1)
		}
	}
}

func runSourceCrash(t *testing.T, stateDir, path, cursor, hook, marker string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSourceCrashHelper$")
	cmd.Env = append(os.Environ(),
		"LOGFILE_CRASH_HELPER=1",
		"LOGFILE_CRASH_STATE="+stateDir,
		"LOGFILE_CRASH_PATH="+path,
		"LOGFILE_CRASH_CURSOR="+cursor,
		"LOGFILE_CRASH_HOOK="+hook,
		"LOGFILE_CRASH_MARKER="+marker,
	)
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

func setupAReadAndRotateToB(t *testing.T) (dir, stateDir, path string, cA source.Cursor) {
	t.Helper()
	dir = t.TempDir()
	stateDir = dir + "/state"
	path = filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")
	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	data, cur, err := s.Next(context.Background())
	if err != nil || string(data) != "a1\n" {
		t.Fatalf("read A: data=%q err=%v", data, err)
	}
	cA = cur
	_ = s.Close()
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	return dir, stateDir, path, cA
}

func loadJournalAt(t *testing.T, stateDir, path string) []handoffEntry {
	t.Helper()
	stream := record.StreamID(fmt.Sprintf("file://inst@%s", path))
	log := newHandoffLog(stream, stateDir)
	if err := log.load(); err != nil {
		t.Fatalf("load journal: %v", err)
	}
	return log.entries
}

func pumpSourceUntil(t *testing.T, s *Source, want string) []string {
	t.Helper()
	var got []string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		data, _, err := s.Next(ctx)
		cancel()
		if len(data) > 0 {
			got = append(got, string(data))
			if string(data) == want {
				return got
			}
			continue
		}
		if errors.Is(err, context.DeadlineExceeded) {
			continue
		}
		if errors.Is(err, source.ErrReset) {
			if _, serr := s.StartEpoch(context.Background()); serr != nil {
				t.Fatalf("StartEpoch: %v", serr)
			}
			continue
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
	}
	t.Fatalf("等待 %q 超时，已读到 %v", want, got)
	return got
}

func TestCrashBeforeHandoffLosesBNotC(t *testing.T) {
	_, stateDir, path, cA := setupAReadAndRotateToB(t)
	marker := filepath.Join(t.TempDir(), "marker")
	runSourceCrash(t, stateDir, path, string(cA), "before_handoff", marker)

	entries := loadJournalAt(t, stateDir, path)
	if len(entries) != 1 {
		t.Fatalf("H1 崩溃时 B 尚未落盘，journal 应只有 A，实际 %+v", entries)
	}
	// H1 的边界：B 没有被持久化发现。把 B 移走并创建 C 后，B 不再保证
	// 可恢复；但恢复过程不能读错文件，必须正常读 C。
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New recover: %v", err)
	}
	defer s.Close()
	if err := s.Resume(cA); err != nil {
		t.Fatalf("Resume recover: %v", err)
	}
	got := pumpSourceUntil(t, s, "c1\n")
	for _, g := range got {
		if strings.Contains(g, "b1") {
			t.Fatalf("未落盘的 B 被错误恢复：%v", got)
		}
	}
	if len(got) == 0 || got[len(got)-1] != "c1\n" {
		t.Fatalf("H1 恢复应读到 C，实际 %v", got)
	}
}

func TestCrashAfterHandoffRecoverB(t *testing.T) {
	for _, hook := range []string{"after_handoff", "after_pin"} {
		t.Run(hook, func(t *testing.T) {
			_, stateDir, path, cA := setupAReadAndRotateToB(t)
			marker := filepath.Join(t.TempDir(), "marker")
			runSourceCrash(t, stateDir, path, string(cA), hook, marker)

			entries := loadJournalAt(t, stateDir, path)
			if len(entries) != 2 {
				t.Fatalf("H2/H3 崩溃时 B 应已落盘，journal=%+v", entries)
			}
			s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
				WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
			if err != nil {
				t.Fatalf("New recover: %v", err)
			}
			defer s.Close()
			if err := s.Resume(cA); err != nil {
				t.Fatalf("Resume recover: %v", err)
			}
			got := pumpSourceUntil(t, s, "b1\n")
			if len(got) == 0 || got[len(got)-1] != "b1\n" {
				t.Fatalf("H2/H3 恢复应读到 B，实际 %v", got)
			}
		})
	}
}

func TestCrashAfterBPartiallyAckedResumesRemaining(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")
	s1, err := New("inst", path, 5*time.Millisecond, 3, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s1.Next(context.Background()); err != nil {
		t.Fatalf("read A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\nb2\n")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		data, _, err := s1.Next(ctx)
		if len(data) > 0 {
			t.Fatalf("不应在切换 B 之前读到 %q", data)
		}
		if errors.Is(err, source.ErrReset) {
			if _, err := s1.StartEpoch(ctx); err != nil {
				t.Fatalf("StartEpoch B: %v", err)
			}
			break
		}
		if err != nil {
			t.Fatalf("等待 A 排空: %v", err)
		}
	}
	data, cB1, err := s1.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("B 第一条: data=%q err=%v", data, err)
	}
	_ = s1.Close()

	// 模拟“B 第一条已 ack，进程被杀”：重启后从 cB1 继续，不重复不丢。
	s2, err := New("inst", path, 5*time.Millisecond, 3, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cB1); err != nil {
		t.Fatalf("Resume cB1: %v", err)
	}
	data, _, err = s2.Next(context.Background())
	if err != nil || string(data) != "b2\n" {
		t.Fatalf("H6 应从 B 已 ack 的位置续读 b2，data=%q err=%v", data, err)
	}
}

func TestCrashAfterBReadBeforeSwitchCReadsC(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a1\n")
	s1, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s1.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, _, err := s1.Next(context.Background()); err != nil {
		t.Fatalf("read A: %v", err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatalf("rename A: %v", err)
	}
	writeFile(t, path, "b1\n")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		_, _, err := s1.Next(ctx)
		if errors.Is(err, source.ErrReset) {
			if _, err := s1.StartEpoch(ctx); err != nil {
				t.Fatalf("StartEpoch B: %v", err)
			}
			break
		}
		if err != nil {
			t.Fatalf("wait A drain: %v", err)
		}
	}
	data, cB, err := s1.Next(context.Background())
	if err != nil || string(data) != "b1\n" {
		t.Fatalf("read B: data=%q err=%v", data, err)
	}
	// C 已经出现并被日志记录，但 B 刚读完、尚未切到 C 时进程被杀。
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")
	s1.mu.Lock()
	err = s1.checkLocked()
	s1.mu.Unlock()
	if err != nil {
		t.Fatalf("pin C: %v", err)
	}
	_ = s1.Close()

	s2, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(5*time.Millisecond))
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	defer s2.Close()
	if err := s2.Resume(cB); err != nil {
		t.Fatalf("Resume cB: %v", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if _, _, err := s2.Next(ctx2); !errors.Is(err, source.ErrReset) {
		t.Fatalf("H7 应切到 C，实际 %v", err)
	}
	if _, err := s2.StartEpoch(ctx2); err != nil {
		t.Fatalf("StartEpoch C: %v", err)
	}
	data, _, err = s2.Next(context.Background())
	if err != nil || string(data) != "c1\n" {
		t.Fatalf("H7 应读到 C，data=%q err=%v", data, err)
	}
}

func TestCrashAfterHandoffThenBRenamedRecoversBAndC(t *testing.T) {
	_, stateDir, path, cA := setupAReadAndRotateToB(t)
	marker := filepath.Join(t.TempDir(), "marker")
	runSourceCrash(t, stateDir, path, string(cA), "after_handoff", marker)

	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatalf("rename B: %v", err)
	}
	writeFile(t, path, "c1\n")

	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New recover: %v", err)
	}
	defer s.Close()
	if err := s.Resume(cA); err != nil {
		t.Fatalf("Resume recover: %v", err)
	}
	got := pumpSourceUntil(t, s, "c1\n")
	if len(got) != 2 || got[0] != "b1\n" || got[1] != "c1\n" {
		t.Fatalf("H9 应按顺序恢复 B（改名后）再 C，实际 %v", got)
	}
}

func TestCrashAfterHandoffThenCurrentDeletedRecoversB(t *testing.T) {
	_, stateDir, path, cA := setupAReadAndRotateToB(t)
	marker := filepath.Join(t.TempDir(), "marker")
	runSourceCrash(t, stateDir, path, string(cA), "after_handoff", marker)

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove A: %v", err)
	}
	s, err := New("inst", path, 5*time.Millisecond, 1024, 1<<20,
		WithStateDir(stateDir), WithDrainWindow(20*time.Millisecond))
	if err != nil {
		t.Fatalf("New recover: %v", err)
	}
	defer s.Close()
	err = s.Resume(cA)
	if err == nil {
	} else if errors.Is(err, source.ErrReset) {
		if _, serr := s.StartEpoch(context.Background()); serr != nil {
			t.Fatalf("H10 StartEpoch: %v", serr)
		}
	} else {
		t.Fatalf("H10 Resume: %v", err)
	}
	got := pumpSourceUntil(t, s, "b1\n")
	if len(got) == 0 || got[len(got)-1] != "b1\n" {
		t.Fatalf("H10 当前文件丢失后应从 pending B 继续，实际 %v", got)
	}
}
