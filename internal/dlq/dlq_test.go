package dlq

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"logagent/internal/record"
)

func restoreVar[T any](t *testing.T, target *T) {
	t.Helper()
	old := *target
	t.Cleanup(func() { *target = old })
}

func preparedDir(t *testing.T) string {
	t.Helper()
	dir, err := Prepare(t.TempDir())
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	return dir
}

func expectedPath(dir string, stream record.StreamID) string {
	sum := sha256.Sum256([]byte(stream))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".jsonl")
}

func TestPrepareCreatesDirectoryAndProbe(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	dir, err := Prepare(stateDir)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if dir != filepath.Join(stateDir, "dlq") {
		t.Fatalf("Prepare 返回 %q", dir)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Fatalf("DLQ 目录 mode = %v，期望目录 0700", fi.Mode())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("探针文件应已删除，实际残留：%v", entries)
	}

	// 再次 Prepare 必须幂等，并接受已存在的合规目录。
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("第二次 Prepare: %v", err)
	}
}

func TestPrepareValidatesExistingDirectory(t *testing.T) {
	t.Run("bad mode is not auto chmod", func(t *testing.T) {
		stateDir := t.TempDir()
		dir := filepath.Join(stateDir, "dlq")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := Prepare(stateDir); err == nil {
			t.Fatal("已有 0755 目录应启动失败")
		}
		fi, _ := os.Lstat(dir)
		if fi.Mode().Perm() != 0o755 {
			t.Fatalf("失败路径不得自动 chmod，实际 mode=%#o", fi.Mode().Perm())
		}
	})

	t.Run("plain file", func(t *testing.T) {
		stateDir := t.TempDir()
		dir := filepath.Join(stateDir, "dlq")
		if err := os.WriteFile(dir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Prepare(stateDir); err == nil {
			t.Fatal("dlq 是普通文件时应启动失败")
		}
	})

	t.Run("symlink", func(t *testing.T) {
		stateDir := t.TempDir()
		target := filepath.Join(t.TempDir(), "real")
		if err := os.MkdirAll(target, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(target, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(stateDir, "dlq")); err != nil {
			t.Fatal(err)
		}
		if _, err := Prepare(stateDir); err == nil {
			t.Fatal("dlq 是符号链接时应启动失败")
		}
	})

	t.Run("owner mismatch", func(t *testing.T) {
		stateDir := t.TempDir()
		dir := filepath.Join(stateDir, "dlq")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		restoreVar(t, &fileOwnerUIDFn)
		fileOwnerUIDFn = func(os.FileInfo) (int, bool) { return currentUIDFn() + 1, true }
		if _, err := Prepare(stateDir); err == nil {
			t.Fatal("目录属主不是当前用户时应启动失败")
		}
	})
}

func TestPrepareProbeFailures(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T)
	}{
		{
			name: "create",
			setup: func(t *testing.T) {
				restoreVar(t, &probeCreateFn)
				probeCreateFn = func(string) (*os.File, error) { return nil, errors.New("probe create boom") }
			},
		},
		{
			name: "write",
			setup: func(t *testing.T) {
				restoreVar(t, &writeFileFn)
				writeFileFn = func(*os.File, []byte) error { return errors.New("probe write boom") }
			},
		},
		{
			name: "file fsync",
			setup: func(t *testing.T) {
				restoreVar(t, &syncFileFn)
				syncFileFn = func(*os.File) error { return errors.New("probe fsync boom") }
			},
		},
		{
			name: "dir fsync",
			setup: func(t *testing.T) {
				restoreVar(t, &syncDirFn)
				syncDirFn = func(string) error { return errors.New("probe dir fsync boom") }
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			dir := filepath.Join(stateDir, "dlq")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			tc.setup(t)
			if _, err := Prepare(stateDir); err == nil {
				t.Fatalf("探针 %s 失败时 Prepare 应失败", tc.name)
			}
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), ".dlq-probe-") {
					t.Fatalf("探针失败后应尝试清理探针文件，残留 %q", e.Name())
				}
			}
		})
	}
}

func TestPrepareIgnoresCrashLeftoverProbeFiles(t *testing.T) {
	stateDir := t.TempDir()
	dir := filepath.Join(stateDir, "dlq")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	leftover := filepath.Join(dir, ".dlq-probe-crashed")
	if err := os.WriteFile(leftover, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("崩溃遗留的探针文件不应阻止启动：%v", err)
	}
	if _, err := os.Stat(leftover); err != nil {
		t.Fatalf("Prepare 不应删除其他进程遗留的探针文件：%v", err)
	}
}

func TestWriterWritesJSONL(t *testing.T) {
	dir := preparedDir(t)
	stream := record.StreamID("file://inst@/var/log/app.log")
	w := NewWriter(dir, stream)
	if w.Path() != expectedPath(dir, stream) {
		t.Fatalf("DLQ 路径 = %q，期望 %q", w.Path(), expectedPath(dir, stream))
	}

	var syncCount int
	var mu sync.Mutex
	restoreVar(t, &syncDirFn)
	syncDirFn = func(d string) error {
		mu.Lock()
		syncCount++
		mu.Unlock()
		return nil
	}

	readAt := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	raw := []byte{0xff, 'x'}
	rec := record.Record{
		Stream: stream,
		Epoch:  3,
		Offset: 17,
		Length: len(raw),
		Width:  len(raw) + 1,
		Data:   raw,
		ReadAt: readAt,
	}
	cause := errors.New("schema rejected")
	if err := w.Write(context.Background(), rec, cause); err != nil {
		t.Fatalf("Write: %v", err)
	}

	fi, err := os.Lstat(w.Path())
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("DLQ 文件 mode = %#o，期望 0600", fi.Mode().Perm())
	}
	mu.Lock()
	gotSync := syncCount
	mu.Unlock()
	if gotSync < 1 {
		t.Fatal("首次创建 DLQ 文件后必须 fsync 父目录")
	}

	data, err := os.ReadFile(w.Path())
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(data) == 0 || data[len(data)-1] != '\n' {
		t.Fatalf("DLQ 行必须以换行结尾：%q", data)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("期望 1 行，实际 %d 行：%q", len(lines), data)
	}

	var got struct {
		V          int            `json:"v"`
		Stream     string         `json:"stream"`
		Key        string         `json:"key"`
		Record     map[string]any `json:"record"`
		Failure    string         `json:"failure"`
		Error      string         `json:"error"`
		RecordedAt string         `json:"recorded_at"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("DLQ 行不是合法 JSON：%v；%q", err, lines[0])
	}
	if got.V != FormatVersion {
		t.Fatalf("v = %d，期望 %d", got.V, FormatVersion)
	}
	if got.Stream != string(stream) {
		t.Fatalf("stream = %q", got.Stream)
	}
	if got.Key != rec.Key().ID() {
		t.Fatalf("key = %q，期望 %q", got.Key, rec.Key().ID())
	}
	if got.Failure != "permanent" || got.Error != cause.Error() {
		t.Fatalf("failure/error 不符：%+v", got)
	}
	if _, err := time.Parse(time.RFC3339Nano, got.RecordedAt); err != nil {
		t.Fatalf("recorded_at 不是 RFC3339 时间：%q", got.RecordedAt)
	}
	if got.Record["offset"].(float64) != 17 || got.Record["width"].(float64) != float64(rec.Width) {
		t.Fatalf("record 字段未保留：%+v", got.Record)
	}
	if string(got.Record["data"].(string)) != "" {
		t.Fatalf("非法 UTF-8 不应写入 data：%+v", got.Record)
	}
	wantB64 := base64.StdEncoding.EncodeToString(raw)
	if got.Record["data_b64"] != wantB64 {
		t.Fatalf("data_b64 = %v，期望 %q", got.Record["data_b64"], wantB64)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("重复 Close: %v", err)
	}
}

func TestWriterRejectsInvalidExistingFile(t *testing.T) {
	stream := record.StreamID("s")
	write := func(t *testing.T, dir string) error {
		t.Helper()
		w := NewWriter(dir, stream)
		return w.Write(context.Background(), newRecord(stream, "x"), errors.New("bad"))
	}

	t.Run("bad mode", func(t *testing.T) {
		dir := preparedDir(t)
		path := expectedPath(dir, stream)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := write(t, dir); err == nil {
			t.Fatal("已有 DLQ 文件权限不是 0600 时应拒绝写入")
		}
	})

	t.Run("symlink", func(t *testing.T) {
		dir := preparedDir(t)
		target := filepath.Join(t.TempDir(), "target.jsonl")
		if err := os.WriteFile(target, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, expectedPath(dir, stream)); err != nil {
			t.Fatal(err)
		}
		if err := write(t, dir); err == nil {
			t.Fatal("DLQ 文件是符号链接时应拒绝写入")
		}
	})

	t.Run("owner mismatch", func(t *testing.T) {
		dir := preparedDir(t)
		path := expectedPath(dir, stream)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		restoreVar(t, &fileOwnerUIDFn)
		fileOwnerUIDFn = func(os.FileInfo) (int, bool) { return currentUIDFn() + 1, true }
		if err := write(t, dir); err == nil {
			t.Fatal("DLQ 文件属主不是当前用户时应拒绝写入")
		}
	})

	t.Run("directory", func(t *testing.T) {
		dir := preparedDir(t)
		if err := os.Mkdir(expectedPath(dir, stream), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := write(t, dir); err == nil {
			t.Fatal("DLQ 路径是目录时应拒绝写入")
		}
	})
}

func TestWriterAppendsAcrossRestart(t *testing.T) {
	dir := preparedDir(t)
	stream := record.StreamID("s")
	w1 := NewWriter(dir, stream)
	if err := w1.Write(context.Background(), newRecord(stream, "one"), errors.New("e1")); err != nil {
		t.Fatalf("Write 1: %v", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// 重新打开：必须追加，不能覆盖或截断。
	w2 := NewWriter(dir, stream)
	if err := w2.Write(context.Background(), newRecord(stream, "two"), errors.New("e2")); err != nil {
		t.Fatalf("Write 2: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}

	lines := readLines(t, expectedPath(dir, stream))
	if len(lines) != 2 {
		t.Fatalf("重启后应有两行，实际 %d：%q", len(lines), lines)
	}
	for i, line := range lines {
		if !json.Valid([]byte(line)) {
			t.Fatalf("第 %d 行不是合法 JSON：%q", i+1, line)
		}
	}
	if !strings.Contains(lines[0], `"one"`) || !strings.Contains(lines[1], `"two"`) {
		t.Fatalf("追加顺序/内容错误：%q", lines)
	}
}

func TestWriterRepairsHalfLineBeforeNextAppend(t *testing.T) {
	dir := preparedDir(t)
	stream := record.StreamID("s")
	path := expectedPath(dir, stream)
	if err := os.WriteFile(path, []byte(`{"v":1,"stream":"s"`), 0o600); err != nil {
		t.Fatal(err)
	}

	w := NewWriter(dir, stream)
	if err := w.Write(context.Background(), newRecord(stream, "fresh"), errors.New("e")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("半行 + 新记录应形成两行，实际 %d：%q", len(lines), data)
	}
	if lines[0] != `{"v":1,"stream":"s"` {
		t.Fatalf("旧半行应原样保留，实际 %q", lines[0])
	}
	if !json.Valid([]byte(lines[1])) {
		t.Fatalf("新记录必须独立成合法 JSON 行：%q", lines[1])
	}
}

func TestWriterRuntimePathChecks(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, path string)
	}{
		{
			name: "removed",
			mutate: func(t *testing.T, path string) {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "replaced",
			mutate: func(t *testing.T, path string) {
				tmp := path + ".new"
				if err := os.WriteFile(tmp, []byte("intruder\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(tmp, path); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "truncated",
			mutate: func(t *testing.T, path string) {
				if err := os.Truncate(path, 0); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "externally appended",
			mutate: func(t *testing.T, path string) {
				f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				if _, err := f.WriteString("\n"); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := preparedDir(t)
			stream := record.StreamID("s")
			path := expectedPath(dir, stream)
			w := NewWriter(dir, stream)
			if err := w.Write(context.Background(), newRecord(stream, "one"), errors.New("e1")); err != nil {
				t.Fatalf("first Write: %v", err)
			}
			tc.mutate(t, path)
			err := w.Write(context.Background(), newRecord(stream, "TWO-UNIQUE"), errors.New("e2"))
			if err == nil {
				t.Fatal("运行期 DLQ 路径/长度变化必须导致写入失败")
			}
			if data, rerr := os.ReadFile(path); rerr == nil && strings.Contains(string(data), "TWO-UNIQUE") {
				t.Fatalf("失败时不得追加后续记录：%q", data)
			}
			// 失败必须是黏性的，不继续尝试。
			if err2 := w.Write(context.Background(), newRecord(stream, "three"), errors.New("e3")); err2 == nil {
				t.Fatal("DLQ Writer 失败后不得恢复继续写入")
			}
			_ = w.Close()
		})
	}
}

func TestWriterWriteAndSyncFailures(t *testing.T) {
	t.Run("write failure", func(t *testing.T) {
		dir := preparedDir(t)
		stream := record.StreamID("s")
		w := NewWriter(dir, stream)
		restoreVar(t, &writeFileFn)
		writeFileFn = func(*os.File, []byte) error { return errors.New("write boom") }
		if err := w.Write(context.Background(), newRecord(stream, "x"), errors.New("e")); err == nil {
			t.Fatal("写入失败必须返回错误")
		}
		if err := w.Write(context.Background(), newRecord(stream, "y"), errors.New("e")); err == nil {
			t.Fatal("写入失败后必须保持失败状态")
		}
	})

	t.Run("file fsync failure", func(t *testing.T) {
		dir := preparedDir(t)
		stream := record.StreamID("s")
		w := NewWriter(dir, stream)
		restoreVar(t, &syncFileFn)
		syncFileFn = func(*os.File) error { return errors.New("fsync boom") }
		if err := w.Write(context.Background(), newRecord(stream, "x"), errors.New("e")); err == nil {
			t.Fatal("fsync 失败必须返回错误")
		}
		syncFileFn = func(f *os.File) error { return f.Sync() }
		if err := w.Write(context.Background(), newRecord(stream, "y"), errors.New("e")); err == nil {
			t.Fatal("fsync 失败后必须保持失败状态")
		}
	})

	t.Run("directory fsync failure on create", func(t *testing.T) {
		dir := preparedDir(t)
		stream := record.StreamID("s")
		w := NewWriter(dir, stream)
		restoreVar(t, &syncDirFn)
		syncDirFn = func(string) error { return errors.New("dir fsync boom") }
		if err := w.Write(context.Background(), newRecord(stream, "x"), errors.New("e")); err == nil {
			t.Fatal("首次创建文件后的目录 fsync 失败必须返回错误")
		}
	})
}

func TestWriterHonorsCanceledContext(t *testing.T) {
	dir := preparedDir(t)
	stream := record.StreamID("s")
	w := NewWriter(dir, stream)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Write(ctx, newRecord(stream, "x"), errors.New("e")); !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消的 context 应返回 context.Canceled，实际 %v", err)
	}
	if _, err := os.Stat(w.Path()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("取消后不应创建 DLQ 文件：%v", err)
	}
}

func newRecord(stream record.StreamID, data string) record.Record {
	return record.Record{
		Stream: stream,
		Epoch:  1,
		Offset: 0,
		Length: len(data),
		Width:  len(data) + 1,
		Data:   []byte(data),
		ReadAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
	}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile %s: %v", path, err)
	}
	if len(data) == 0 {
		return nil
	}
	if data[len(data)-1] != '\n' {
		t.Fatalf("DLQ 文件应以换行结尾：%q", data)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func TestPrepareDoesNotValidateStateDirPermissions(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := Prepare(stateDir)
	if err != nil {
		t.Fatalf("state_dir 权限不属于 DLQ 校验范围，不应拒绝 0755：%v", err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("新建 dlq/ 应为 0700，实际 %#o", fi.Mode().Perm())
	}
}
