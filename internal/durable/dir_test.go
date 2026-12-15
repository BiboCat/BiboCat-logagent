package durable

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestSyncDirAndParent(t *testing.T) {
	dir := t.TempDir()
	if err := SyncDir(dir); err != nil {
		t.Fatalf("SyncDir(%s): %v", dir, err)
	}

	file := filepath.Join(dir, "state.log")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := SyncParent(file); err != nil {
		t.Fatalf("SyncParent(%s): %v", file, err)
	}
}

// TestSyncDirDegradesOnEINVAL 锁定 plan 第 11 条：目录 fsync 返回 EINVAL
// 时必须降级为成功，而不是让“平台不支持”变成启动失败。
func TestSyncDirDegradesOnEINVAL(t *testing.T) {
	dir := t.TempDir()
	err := syncDir(dir, func(*os.File) error { return syscall.EINVAL })
	if err != nil {
		t.Fatalf("EINVAL 应降级为 nil，实际 %v", err)
	}
}

// TestEnsureDirSyncsEachNewLevel 验证多级目录链每次新建后都会返回
// created=true，且已经存在时是 no-op。
func TestEnsureDirSyncsEachNewLevel(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a", "b", "c")

	created, err := EnsureDir(dir, 0o700)
	if err != nil {
		t.Fatalf("EnsureDir: %v", err)
	}
	if !created {
		t.Fatal("新目录链应返回 created=true")
	}
	if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
		t.Fatalf("目录未创建：fi=%v err=%v", fi, err)
	}

	created, err = EnsureDir(dir, 0o700)
	if err != nil {
		t.Fatalf("EnsureDir 第二次: %v", err)
	}
	if created {
		t.Fatal("已存在的目录不应返回 created=true")
	}
}
