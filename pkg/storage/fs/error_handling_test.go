package fs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/avivklas/jaydb/pkg/storage"
)

func TestListReturnsWalkErrorWhenRootRemoved(t *testing.T) {
	dir := t.TempDir()
	drv, err := NewDriver(dir)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	if _, err := drv.Put(context.Background(), "doc1", []byte(`{"a":1}`), ""); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}

	_, _, err = drv.List(context.Background(), "", storage.ListOptions{})
	if err == nil {
		t.Fatalf("expected error from List when root directory is missing, got nil")
	}
}

func TestListRespectsCanceledContext(t *testing.T) {
	dir := t.TempDir()
	drv, err := NewDriver(dir)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	if _, err := drv.Put(context.Background(), "doc1", []byte(`{"a":1}`), ""); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err = drv.List(ctx, "", storage.ListOptions{})
	if err == nil {
		t.Fatalf("expected context cancellation error from List, got nil")
	}
}

func TestPutCreateOnlySurfacesNonNotExistStatError(t *testing.T) {
	dir := t.TempDir()
	drv, err := NewDriver(dir)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}

	// Place a regular file where a parent directory component would need to be,
	// forcing os.Stat("blocker/child.data") to fail with ENOTDIR rather than ENOENT.
	if err := os.WriteFile(filepath.Join(dir, "blocker"), []byte("x"), 0600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, err = drv.Put(context.Background(), "blocker/child", []byte(`{"a":1}`), storage.MatchAnyETag)
	if err == nil {
		t.Fatalf("expected stat error, got nil")
	}
	if err == storage.ErrAlreadyExists || err == storage.ErrNotFound {
		t.Fatalf("expected underlying filesystem stat error, got %v", err)
	}
}
