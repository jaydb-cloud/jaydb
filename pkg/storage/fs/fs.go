package fs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/trace"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/avivklas/jaydb/pkg/storage"
)

// ErrInvalidKey is returned when a storage key attempts path traversal or contains forbidden characters.
var ErrInvalidKey = fmt.Errorf("fs storage: invalid key")

// Driver implements a local filesystem-backed storage driver.
type Driver struct {
	mu      sync.RWMutex
	rootDir string
}

// NewDriver initializes a filesystem storage driver at rootDir.
func NewDriver(rootDir string) (storage.Driver, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("fs storage: failed to resolve root dir: %w", err)
	}
	absRoot = filepath.Clean(absRoot)
	if err := os.MkdirAll(absRoot, 0700); err != nil {
		return nil, fmt.Errorf("fs storage: failed to create root dir: %w", err)
	}
	return &Driver{rootDir: absRoot}, nil
}

// escapeSegment avoids collision between a file key "foo" (stored as "foo.data")
// and a directory segment "foo.data" (e.g. key "foo.data/bar"). Any directory
// segment ending in ".data" or ".dir" is suffixed with ".dir" reversibly.
func escapeDirSegment(seg string) string {
	if strings.HasSuffix(seg, ".data") || strings.HasSuffix(seg, ".dir") {
		return seg + ".dir"
	}
	return seg
}

func unescapeDirSegment(seg string) string {
	if strings.HasSuffix(seg, ".data.dir") || strings.HasSuffix(seg, ".dir.dir") {
		return strings.TrimSuffix(seg, ".dir")
	}
	return seg
}

func (d *Driver) keyToPath(key string) (string, error) {
	if key == "" || strings.ContainsAny(key, "\x00\\") || strings.HasPrefix(key, "/") {
		return "", ErrInvalidKey
	}
	segs := strings.Split(key, "/")
	for i, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return "", ErrInvalidKey
		}
		if i < len(segs)-1 {
			segs[i] = escapeDirSegment(seg)
		}
	}
	cleaned := filepath.Clean(filepath.FromSlash(strings.Join(segs, "/")))
	if cleaned == "." || cleaned == ".." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, ".."+string(os.PathSeparator)) {
		return "", ErrInvalidKey
	}
	full := filepath.Join(d.rootDir, cleaned+".data")
	rel, err := filepath.Rel(d.rootDir, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", ErrInvalidKey
	}
	return full, nil
}

func (d *Driver) pathToKey(rel string) string {
	slash := filepath.ToSlash(strings.TrimSuffix(rel, ".data"))
	segs := strings.Split(slash, "/")
	for i := 0; i < len(segs)-1; i++ {
		segs[i] = unescapeDirSegment(segs[i])
	}
	return strings.Join(segs, "/")
}

func (d *Driver) generateETag(data []byte, modTime time.Time) string {
	h := sha256.New()
	h.Write(data)
	h.Write([]byte(fmt.Sprintf("%d", modTime.UnixNano())))
	return fmt.Sprintf(`"%x"`, h.Sum(nil)[:12])
}

func (d *Driver) Get(ctx context.Context, key string) (*storage.Object, error) {
	defer trace.StartRegion(ctx, "fs.get").End()
	d.mu.RLock()
	defer d.mu.RUnlock()

	filePath, err := d.keyToPath(key)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, storage.ErrNotFound
		}
		return nil, fmt.Errorf("fs storage read error: %w", err)
	}

	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("fs storage stat error: %w", err)
	}

	etag := d.generateETag(data, info.ModTime())

	return &storage.Object{
		Key:     key,
		Value:   data,
		ETag:    etag,
		ModTime: info.ModTime(),
	}, nil
}

func (d *Driver) Put(ctx context.Context, key string, value []byte, expectedETag string) (*storage.Object, error) {
	defer trace.StartRegion(ctx, "fs.put").End()
	d.mu.Lock()
	defer d.mu.Unlock()

	filePath, err := d.keyToPath(key)
	if err != nil {
		return nil, err
	}
	info, statErr := os.Stat(filePath)
	var exists bool
	if statErr == nil {
		exists = true
	} else if !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("fs storage stat existing error: %w", statErr)
	}

	if expectedETag != "" {
		if expectedETag == storage.MatchAnyETag {
			if exists {
				return nil, storage.ErrAlreadyExists
			}
		} else {
			if !exists {
				return nil, storage.ErrNotFound
			}
			existingData, err := os.ReadFile(filePath)
			if err != nil {
				return nil, fmt.Errorf("fs storage read existing error: %w", err)
			}
			currentETag := d.generateETag(existingData, info.ModTime())
			if currentETag != expectedETag {
				return nil, storage.ErrVersionMismatch
			}
		}
	}

	if err := os.MkdirAll(filepath.Dir(filePath), 0700); err != nil {
		return nil, fmt.Errorf("fs storage mkdir error: %w", err)
	}

	tmpPath := fmt.Sprintf("%s.tmp.%d", filePath, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, value, 0600); err != nil {
		if rmErr := os.Remove(tmpPath); rmErr != nil && !os.IsNotExist(rmErr) {
			return nil, fmt.Errorf("fs storage write temp file error: %w", errors.Join(err, fmt.Errorf("cleanup temp file: %w", rmErr)))
		}
		return nil, fmt.Errorf("fs storage write temp file error: %w", err)
	}

	if err := os.Rename(tmpPath, filePath); err != nil {
		if rmErr := os.Remove(tmpPath); rmErr != nil && !os.IsNotExist(rmErr) {
			return nil, fmt.Errorf("fs storage atomic rename error: %w", errors.Join(err, fmt.Errorf("cleanup temp file: %w", rmErr)))
		}
		return nil, fmt.Errorf("fs storage atomic rename error: %w", err)
	}

	newInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("fs storage stat new file error: %w", err)
	}

	newETag := d.generateETag(value, newInfo.ModTime())

	return &storage.Object{
		Key:     key,
		Value:   append([]byte(nil), value...),
		ETag:    newETag,
		ModTime: newInfo.ModTime(),
	}, nil
}

func (d *Driver) Delete(ctx context.Context, key string, expectedETag string) error {
	defer trace.StartRegion(ctx, "fs.delete").End()
	d.mu.Lock()
	defer d.mu.Unlock()

	filePath, err := d.keyToPath(key)
	if err != nil {
		return err
	}
	info, err := os.Stat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return storage.ErrNotFound
		}
		return fmt.Errorf("fs storage stat delete error: %w", err)
	}

	if expectedETag != "" && expectedETag != storage.MatchAnyETag {
		data, readErr := os.ReadFile(filePath)
		if readErr != nil {
			return fmt.Errorf("fs storage read delete error: %w", readErr)
		}
		currentETag := d.generateETag(data, info.ModTime())
		if currentETag != expectedETag {
			return storage.ErrVersionMismatch
		}
	}

	if err := os.Remove(filePath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("fs storage remove file error: %w", err)
	}

	return nil
}

func (d *Driver) List(ctx context.Context, prefix string, opts storage.ListOptions) ([]*storage.KeyMeta, string, error) {
	defer trace.StartRegion(ctx, "fs.list").End()
	d.mu.RLock()
	defer d.mu.RUnlock()

	type candidate struct {
		key  string
		path string
		info os.FileInfo
	}
	var candidates []candidate

	err := filepath.Walk(d.rootDir, func(path string, info os.FileInfo, walkErr error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if walkErr != nil {
			if os.IsNotExist(walkErr) && path != d.rootDir {
				return nil
			}
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		if !strings.HasSuffix(path, ".data") {
			return nil
		}

		rel, relErr := filepath.Rel(d.rootDir, path)
		if relErr != nil {
			return fmt.Errorf("fs storage relative path %q: %w", path, relErr)
		}

		key := d.pathToKey(rel)
		if strings.HasPrefix(key, prefix) {
			if opts.Cursor != "" && key <= opts.Cursor {
				return nil
			}
			candidates = append(candidates, candidate{
				key:  key,
				path: path,
				info: info,
			})
		}
		return nil
	})

	if err != nil {
		return nil, "", fmt.Errorf("fs storage walk error: %w", err)
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].key < candidates[j].key
	})

	var nextCursor string
	if opts.Limit > 0 && len(candidates) > opts.Limit {
		nextCursor = candidates[opts.Limit-1].key
		candidates = candidates[:opts.Limit]
	}

	results := make([]*storage.KeyMeta, 0, len(candidates))
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		data, readErr := os.ReadFile(c.path)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				continue
			}
			return nil, "", fmt.Errorf("fs storage list read %q: %w", c.key, readErr)
		}
		results = append(results, &storage.KeyMeta{
			Key:     c.key,
			Size:    c.info.Size(),
			ETag:    d.generateETag(data, c.info.ModTime()),
			ModTime: c.info.ModTime(),
		})
	}

	return results, nextCursor, nil
}

func (d *Driver) Close() error {
	return nil
}
