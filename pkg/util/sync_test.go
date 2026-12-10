package util

import (
	"path/filepath"
	"testing"
)

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	if err := SyncDir(dir); err != nil {
		t.Fatalf("SyncDir(%q) returned unexpected error: %v", dir, err)
	}
	missing := filepath.Join(dir, "does-not-exist")
	if err := SyncDir(missing); err == nil {
		t.Fatalf("SyncDir(%q) expected error for missing directory", missing)
	}
}
