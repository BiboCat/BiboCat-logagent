package multiline

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"logagent/internal/record"
	"logagent/internal/source"
)

const testStream = record.StreamID("file://test@/var/log/app.log")

func validBoundaryDoc(keys ...source.PositionKey) boundaryDoc {
	return boundaryDoc{
		V:      boundaryVersion,
		Stream: testStream,
		Keys:   keys,
	}
}

func writeBoundaryDoc(t *testing.T, path string, doc boundaryDoc, recompute bool) {
	t.Helper()
	if recompute {
		crc, err := doc.computeCRC()
		if err != nil {
			t.Fatalf("computeCRC: %v", err)
		}
		doc.CRC = crc
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func TestPrepareCreatesAndValidatesMultilineDir(t *testing.T) {
	stateDir := t.TempDir()
	dir, err := Prepare(stateDir)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	want := filepath.Join(stateDir, "multiline")
	if dir != want {
		t.Fatalf("dir = %q，期望 %q", dir, want)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 || fi.Mode().Perm() != 0o700 {
		t.Fatalf("目录属性错误：%v", fi.Mode())
	}
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("重复 Prepare 应成功：%v", err)
	}

	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	if _, err := Prepare(stateDir); err == nil || !strings.Contains(err.Error(), "0700") {
		t.Fatalf("已有目录权限不符应失败，实际 %v", err)
	}
}

func TestPrepareRejectsNonDirectoryAndSymlink(t *testing.T) {
	stateDir := t.TempDir()
	path := filepath.Join(stateDir, "multiline")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Prepare(stateDir); err == nil {
		t.Fatal("普通文件占位时应失败")
	}

	stateDir2 := t.TempDir()
	target := filepath.Join(stateDir2, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.Symlink(target, filepath.Join(stateDir2, "multiline")); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := Prepare(stateDir2); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("符号链接目录应失败，实际 %v", err)
	}
}

func TestFileBoundaryStoreRoundTripReplaceAndClear(t *testing.T) {
	stateDir := t.TempDir()
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	store := newFileBoundaryStore(stateDir, testStream)

	keys, err := store.Load()
	if err != nil || len(keys) != 0 {
		t.Fatalf("缺失边界应视为正常空，得到 %v err=%v", keys, err)
	}

	k1 := source.PositionKey("1:2:3")
	if err := store.Save([]source.PositionKey{k1}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	fi, err := os.Lstat(store.path)
	if err != nil {
		t.Fatalf("Lstat file: %v", err)
	}
	if !fi.Mode().IsRegular() || fi.Mode().Perm() != 0o600 {
		t.Fatalf("边界文件必须是 0600 普通文件：%v", fi.Mode())
	}
	keys, err = store.Load()
	if err != nil || len(keys) != 1 || keys[0] != k1 {
		t.Fatalf("Load = %v err=%v，期望 %q", keys, err, k1)
	}

	k2 := source.PositionKey("1:2:9")
	if err := store.Save([]source.PositionKey{k2}); err != nil {
		t.Fatalf("Save replace: %v", err)
	}
	keys, err = store.Load()
	if err != nil || len(keys) != 1 || keys[0] != k2 {
		t.Fatalf("替换后 Load = %v err=%v，期望 %q", keys, err, k2)
	}
	// 每次覆盖，不累积历史；也不应遗留临时文件。
	leftovers, err := filepath.Glob(filepath.Join(store.dir, ".tmp-boundary-*"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("不应遗留临时文件：%v", leftovers)
	}

	if err := store.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	keys, err = store.Load()
	if err != nil || len(keys) != 0 {
		t.Fatalf("Clear 后 Load = %v err=%v", keys, err)
	}
	if err := store.Clear(); err != nil {
		t.Fatalf("Clear again: %v", err)
	}
}

func TestFileBoundaryStoreRejectsCorruptFiles(t *testing.T) {
	stateDir := t.TempDir()
	if _, err := Prepare(stateDir); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	store := newFileBoundaryStore(stateDir, testStream)

	cases := []struct {
		name  string
		setup func(t *testing.T)
	}{
		{
			name: "invalid json",
			setup: func(t *testing.T) {
				if err := os.WriteFile(store.path, []byte("{"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			},
		},
		{
			name: "bad version",
			setup: func(t *testing.T) {
				doc := validBoundaryDoc("k")
				doc.V = 2
				writeBoundaryDoc(t, store.path, doc, true)
			},
		},
		{
			name: "stream mismatch",
			setup: func(t *testing.T) {
				doc := validBoundaryDoc("k")
				doc.Stream = "file://other@/a.log"
				writeBoundaryDoc(t, store.path, doc, true)
			},
		},
		{
			name: "crc mismatch",
			setup: func(t *testing.T) {
				doc := validBoundaryDoc("k")
				writeBoundaryDoc(t, store.path, doc, false)
				doc.CRC = "00000000"
				writeBoundaryDoc(t, store.path, doc, false)
			},
		},
		{
			name: "two keys",
			setup: func(t *testing.T) {
				writeBoundaryDoc(t, store.path, validBoundaryDoc("k1", "k2"), true)
			},
		},
		{
			name: "empty key",
			setup: func(t *testing.T) {
				writeBoundaryDoc(t, store.path, validBoundaryDoc(""), true)
			},
		},
		{
			name: "wrong mode",
			setup: func(t *testing.T) {
				writeBoundaryDoc(t, store.path, validBoundaryDoc("k"), true)
				if err := os.Chmod(store.path, 0o644); err != nil {
					t.Fatalf("Chmod: %v", err)
				}
			},
		},
		{
			name: "symlink",
			setup: func(t *testing.T) {
				target := filepath.Join(t.TempDir(), "target.json")
				writeBoundaryDoc(t, target, validBoundaryDoc("k"), true)
				if err := os.Remove(store.path); err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("Remove: %v", err)
				}
				if err := os.Symlink(target, store.path); err != nil {
					t.Fatalf("Symlink: %v", err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(store.path)
			tc.setup(t)
			keys, err := store.Load()
			if err == nil {
				t.Fatalf("应拒绝损坏/非法边界文件，得到 keys=%v", keys)
			}
		})
	}
}

func TestFileBoundaryStoreSaveFailsWhenDirIsNotDirectory(t *testing.T) {
	stateDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(stateDir, "multiline"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	store := newFileBoundaryStore(stateDir, testStream)
	if err := store.Save([]source.PositionKey{"k"}); err == nil {
		t.Fatal("目录不可用时 Save 应失败")
	}
}

func TestSingleLineWrapperDoesNotTouchBoundaryDir(t *testing.T) {
	stateDir := t.TempDir()
	src := newTestLineSource(testStream, testLineStep{lines: linesAt(0, "a\n")})
	w, err := New(src, WithStateDir(stateDir))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := w.Resume(""); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if records, err := w.NextRecords(context.Background()); err != nil || len(records) != 1 {
		t.Fatalf("NextRecords: records=%+v err=%v", records, err)
	}
	if _, err := os.Lstat(filepath.Join(stateDir, "multiline")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("单行模式不应创建/读取 multiline 目录，Lstat err=%v", err)
	}
}
