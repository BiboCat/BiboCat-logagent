package durable

import (
	"os"
	"path/filepath"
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
