package cache

import (
	"container/list"
	"context"
	"fmt"
	"runtime/trace"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/avivklas/jaydb/pkg/errreport"
	"github.com/avivklas/jaydb/pkg/storage"
)

// DefaultListTTL is the default freshness window for list cache pages.
// Default to 24 hours matching document cache, with eviction driven by LRU
// and invalidations, while idle entries expire after TTL.
const DefaultListTTL = 24 * time.Hour

// DefaultListMaxPages is the default cap on cached list pages.
const DefaultListMaxPages = 500

// ListConfig configures the list cache behavior.
type ListConfig struct {
	TTL      time.Duration
	MaxPages int
	FixedTTL bool
	Budget   *Budget
}

// ListCacheKey identifies a distinct listing query.
type ListCacheKey struct {
	Prefix string
	Cursor string
	Limit  int
}

func (k ListCacheKey) String() string {
	return fmt.Sprintf("%s|%s|%d", k.Prefix, k.Cursor, k.Limit)
}

type listCacheEntry struct {
	key          ListCacheKey
	items        []*storage.KeyMeta
	nextCursor   string
	fetchedAt    time.Time
	lastAccessed time.Time
	size         int64
}

type listSingleflightCall struct {
	done chan struct{}
	val  []*storage.KeyMeta
	next string
	err  error
}

// ListCache provides in-memory caching for storage.Driver.List queries with
// LRU eviction, singleflight stampede coalescing, and prefix invalidation on writes.
type ListCache struct {
	driver   storage.Driver
	ttl      time.Duration
	max      int
	fixedTTL bool
	budget   *Budget

	mu    sync.Mutex
	items map[ListCacheKey]*list.Element // key -> *list.Element(*listCacheEntry)
	lru   *list.List

	sfCalls sync.Map // map[ListCacheKey]*listSingleflightCall

	// Metrics
	hits          uint64
	misses        uint64
	sfHits        uint64
	evictions     uint64
	invalidations uint64
}

func estimateListEntrySize(k ListCacheKey, metas []*storage.KeyMeta, next string) int64 {
	size := int64(len(k.Prefix) + len(k.Cursor) + len(next) + 96)
	for _, m := range metas {
		if m == nil {
			continue
		}
		size += int64(len(m.Key) + len(m.ETag) + 64)
	}
	return size
}

// NewListCache initializes a list query cache.
func NewListCache(driver storage.Driver, cfg ListConfig) *ListCache {
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultListTTL
	}
	max := cfg.MaxPages
	if max <= 0 {
		max = DefaultListMaxPages
	}

	c := &ListCache{
		driver:   driver,
		ttl:      ttl,
		max:      max,
		fixedTTL: cfg.FixedTTL,
		budget:   cfg.Budget,
		items:    make(map[ListCacheKey]*list.Element),
		lru:      list.New(),
	}
	if cfg.Budget != nil {
		cfg.Budget.Register(c)
	}
	return c
}

// Close unregisters the ListCache from its Budget (releasing all reserved bytes).
func (c *ListCache) Close() {
	if c.budget != nil {
		c.budget.Unregister(c)
		return
	}
	c.Purge()
}

// EvictOldest implements Evictor for shared Budget enforcement.
func (c *ListCache) EvictOldest() (freed int64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	oldest := c.lru.Back()
	if oldest == nil {
		return 0, false
	}
	entry := oldest.Value.(*listCacheEntry)
	freed = entry.size
	delete(c.items, entry.key)
	c.lru.Remove(oldest)
	atomic.AddUint64(&c.evictions, 1)
	return freed, true
}

func (c *ListCache) isFresh(entry *listCacheEntry, now time.Time) bool {
	if c.ttl <= 0 {
		return true
	}
	ref := entry.lastAccessed
	if c.fixedTTL {
		ref = entry.fetchedAt
	}
	return now.Sub(ref) < c.ttl
}

// ListPage returns a page of listed keys, serving from cache if fresh or fetching from storage.
func (c *ListCache) ListPage(ctx context.Context, prefix string, opts storage.ListOptions) ([]*storage.KeyMeta, string, error) {
	defer trace.StartRegion(ctx, "list_cache.list_page").End()

	k := ListCacheKey{
		Prefix: prefix,
		Cursor: opts.Cursor,
		Limit:  opts.Limit,
	}

	// 1. Fast path: check cache
	now := time.Now()
	var expiredFreed int64
	c.mu.Lock()
	if el, found := c.items[k]; found {
		entry := el.Value.(*listCacheEntry)
		if c.isFresh(entry, now) {
			entry.lastAccessed = now
			c.lru.MoveToFront(el)
			items := copyMetas(entry.items)
			next := entry.nextCursor
			c.mu.Unlock()
			atomic.AddUint64(&c.hits, 1)
			return items, next, nil
		}
		// Expired: remove immediately
		expiredFreed = entry.size
		c.lru.Remove(el)
		delete(c.items, k)
	}
	c.mu.Unlock()
	if expiredFreed > 0 && c.budget != nil {
		c.budget.Release(expiredFreed)
	}

	// 2. Singleflight coalescing for concurrent misses
	call := &listSingleflightCall{done: make(chan struct{})}
	actual, loaded := c.sfCalls.LoadOrStore(k, call)
	if loaded {
		atomic.AddUint64(&c.sfHits, 1)
		sfCall := actual.(*listSingleflightCall)
		select {
		case <-sfCall.done:
			if sfCall.err != nil {
				return nil, "", sfCall.err
			}
			return copyMetas(sfCall.val), sfCall.next, nil
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}

	atomic.AddUint64(&c.misses, 1)

	defer func() {
		if r := recover(); r != nil {
			call.err = fmt.Errorf("list cache singleflight panic: %v", r)
			errreport.ReportPanic(ctx, "cache.list", "singleflight_list", r)
			c.sfCalls.Delete(k)
			close(call.done)
			panic(r)
		}
		c.sfCalls.Delete(k)
		close(call.done)
	}()

	// Re-check cache under lock: another leader may have admitted right before LoadOrStore
	now = time.Now()
	c.mu.Lock()
	if el, found := c.items[k]; found {
		entry := el.Value.(*listCacheEntry)
		if c.isFresh(entry, now) {
			entry.lastAccessed = now
			c.lru.MoveToFront(el)
			items := copyMetas(entry.items)
			next := entry.nextCursor
			c.mu.Unlock()
			atomic.AddUint64(&c.hits, 1)
			call.val = items
			call.next = next
			return items, next, nil
		}
	}
	c.mu.Unlock()

	metas, next, err := c.driver.List(ctx, prefix, opts)
	call.val = metas
	call.next = next
	call.err = err

	if err != nil {
		return nil, "", err
	}

	// 3. Admit to cache (reserve budget BEFORE acquiring c.mu to respect lock ordering)
	entrySize := estimateListEntrySize(k, metas, next)
	if c.budget != nil && !c.budget.Reserve(entrySize) {
		return copyMetas(metas), next, nil
	}

	var releaseBytes int64
	c.mu.Lock()
	now = time.Now()
	if el, found := c.items[k]; found {
		entry := el.Value.(*listCacheEntry)
		releaseBytes += entry.size
		entry.items = copyMetas(metas)
		entry.nextCursor = next
		entry.fetchedAt = now
		entry.lastAccessed = now
		entry.size = entrySize
		c.lru.MoveToFront(el)
	} else {
		// Evict oldest if capacity reached
		for c.lru.Len() >= c.max {
			oldest := c.lru.Back()
			if oldest == nil {
				break
			}
			oldEntry := oldest.Value.(*listCacheEntry)
			releaseBytes += oldEntry.size
			delete(c.items, oldEntry.key)
			c.lru.Remove(oldest)
			atomic.AddUint64(&c.evictions, 1)
		}

		c.items[k] = c.lru.PushFront(&listCacheEntry{
			key:          k,
			items:        copyMetas(metas),
			nextCursor:   next,
			fetchedAt:    now,
			lastAccessed: now,
			size:         entrySize,
		})
	}
	c.mu.Unlock()

	if releaseBytes > 0 && c.budget != nil {
		c.budget.Release(releaseBytes)
	}

	return copyMetas(metas), next, nil
}

// InvalidateKey prunes every cached listing whose Prefix matches key.
// Called whenever a document is written or deleted.
func (c *ListCache) InvalidateKey(key string) {
	var freed int64
	c.mu.Lock()
	var toRemove []*list.Element
	for _, el := range c.items {
		entry := el.Value.(*listCacheEntry)
		// If key has entry.key.Prefix as prefix, this write affects that list.
		// Example: entry.key.Prefix = "users/", key = "users/1" -> matches
		// Example: entry.key.Prefix = "", key = "users/1" -> matches (root list)
		if entry.key.Prefix == "" || strings.HasPrefix(key, entry.key.Prefix) {
			toRemove = append(toRemove, el)
		}
	}

	for _, el := range toRemove {
		entry := el.Value.(*listCacheEntry)
		freed += entry.size
		c.lru.Remove(el)
		delete(c.items, entry.key)
		atomic.AddUint64(&c.invalidations, 1)
	}
	c.mu.Unlock()

	if freed > 0 && c.budget != nil {
		c.budget.Release(freed)
	}
}

// InvalidatePrefix prunes every cached listing under or overlapping prefix.
func (c *ListCache) InvalidatePrefix(prefix string) {
	var freed int64
	c.mu.Lock()
	var toRemove []*list.Element
	for _, el := range c.items {
		entry := el.Value.(*listCacheEntry)
		if prefix == "" || entry.key.Prefix == "" ||
			strings.HasPrefix(entry.key.Prefix, prefix) ||
			strings.HasPrefix(prefix, entry.key.Prefix) {
			toRemove = append(toRemove, el)
		}
	}

	for _, el := range toRemove {
		entry := el.Value.(*listCacheEntry)
		freed += entry.size
		c.lru.Remove(el)
		delete(c.items, entry.key)
		atomic.AddUint64(&c.invalidations, 1)
	}
	c.mu.Unlock()

	if freed > 0 && c.budget != nil {
		c.budget.Release(freed)
	}
}

// Purge removes all cached listing pages.
func (c *ListCache) Purge() {
	var freed int64
	c.mu.Lock()
	for _, el := range c.items {
		freed += el.Value.(*listCacheEntry).size
	}
	c.items = make(map[ListCacheKey]*list.Element)
	c.lru.Init()
	c.mu.Unlock()

	if freed > 0 && c.budget != nil {
		c.budget.Release(freed)
	}
}

// Size returns the count of currently cached listing pages.
func (c *ListCache) Size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// Stats returns hit/miss/eviction counters.
func (c *ListCache) Stats() (hits, misses, sfHits, evictions, invalidations uint64) {
	return atomic.LoadUint64(&c.hits),
		atomic.LoadUint64(&c.misses),
		atomic.LoadUint64(&c.sfHits),
		atomic.LoadUint64(&c.evictions),
		atomic.LoadUint64(&c.invalidations)
}

func copyMetas(src []*storage.KeyMeta) []*storage.KeyMeta {
	if src == nil {
		return nil
	}
	dst := make([]*storage.KeyMeta, len(src))
	for i, m := range src {
		if m == nil {
			continue
		}
		cp := *m
		dst[i] = &cp
	}
	return dst
}
