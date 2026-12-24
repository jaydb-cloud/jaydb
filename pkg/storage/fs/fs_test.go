package fs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/avivklas/jaydb/pkg/storage"
)

func TestFSDriver_CRUD_CAS(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "s3db_fs_test_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	driver, err := NewDriver(tmpDir)
	if err != nil {
		t.Fatalf("failed to create fs driver: %v", err)
	}

	// 1. Get non-existent
	_, err = driver.Get(ctx, "users/1/profile")
	if err != storage.ErrNotFound {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// 2. Put create
	obj1, err := driver.Put(ctx, "users/1/profile", []byte("alice"), storage.MatchAnyETag)
	if err != nil {
		t.Fatalf("unexpected put error: %v", err)
	}

	// 3. Put with wrong etag
	_, err = driver.Put(ctx, "users/1/profile", []byte("bob"), `"wrong"`)
	if err != storage.ErrVersionMismatch {
		t.Fatalf("expected ErrVersionMismatch, got %v", err)
	}

	// 4. Put with correct etag
	obj2, err := driver.Put(ctx, "users/1/profile", []byte("bob"), obj1.ETag)
	if err != nil {
		t.Fatalf("unexpected update error: %v", err)
	}

	// 5. Read back
	readObj, err := driver.Get(ctx, "users/1/profile")
	if err != nil {
		t.Fatalf("unexpected get error: %v", err)
	}
	if string(readObj.Value) != "bob" {
		t.Fatalf("expected 'bob', got '%s'", readObj.Value)
	}
	if readObj.ETag != obj2.ETag {
		t.Fatalf("expected etag %s, got %s", obj2.ETag, readObj.ETag)
	}

	// 6. Delete
	if err := driver.Delete(ctx, "users/1/profile", obj2.ETag); err != nil {
		t.Fatalf("unexpected delete error: %v", err)
	}
}

func TestFSDriver_PathTraversalAndPermissions(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "data")
	secretFile := filepath.Join(parent, "outside.txt")
	if err := os.WriteFile(secretFile, []byte("secret"), 0600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}

	driver, err := NewDriver(root)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}

	ctx := context.Background()
	badKeys := []string{
		"",
		"../outside.txt",
		"a/../../outside.txt",
		"/etc/passwd",
		"a\\..\\outside.txt",
		"a/./b",
		"a//b",
		"bad\x00key",
		"..",
		".",
	}
	for _, key := range badKeys {
		if _, err := driver.Get(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Get(%q): got %v, want ErrInvalidKey", key, err)
		}
		if _, err := driver.Put(ctx, key, []byte("x"), storage.MatchAnyETag); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Put(%q): got %v, want ErrInvalidKey", key, err)
		}
		if err := driver.Delete(ctx, key, ""); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Delete(%q): got %v, want ErrInvalidKey", key, err)
		}
	}

	// Verify outside file untouched.
	got, err := os.ReadFile(secretFile)
	if err != nil || string(got) != "secret" {
		t.Fatalf("outside file was modified or removed: %q err=%v", string(got), err)
	}

	// Verify created objects and parent directories are restricted to owner-only permissions.
	if _, err := driver.Put(ctx, "nested/doc.json", []byte(`{"ok":true}`), storage.MatchAnyETag); err != nil {
		t.Fatalf("Put valid key: %v", err)
	}
	fileInfo, err := os.Stat(filepath.Join(root, "nested", "doc.json.data"))
	if err != nil {
		t.Fatalf("stat object: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm&0077 != 0 {
		t.Errorf("object file mode = %o, expected no group/other permissions", perm)
	}
	dirInfo, err := os.Stat(filepath.Join(root, "nested"))
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm&0077 != 0 {
		t.Errorf("object dir mode = %o, expected no group/other permissions", perm)
	}
}
