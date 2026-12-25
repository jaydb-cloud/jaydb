package cache

import (
	"context"
	"testing"
	"time"

	"github.com/avivklas/jaydb/pkg/storage"
	"github.com/avivklas/jaydb/pkg/storage/memory"
)

func TestFixedTTL_ExpiresDespiteContinuousReads(t *testing.T) {
	ctx := context.Background()
	drv := memory.NewDriver()
	mgr := NewManagerWithConfig(drv, Config{
		TTL:      60 * time.Millisecond,
		FixedTTL: true,
	})
	if _, err := mgr.Put(ctx, "k", []byte("v1"), ""); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := drv.Delete(ctx, "k", ""); err != nil {
		t.Fatalf("driver delete: %v", err)
	}

	// Read every 20ms for 100ms: FixedTTL MUST expire based on FetchedAt, not LastAccessed.
	expired := false
	for i := 0; i < 6; i++ {
		time.Sleep(20 * time.Millisecond)
		if _, err := mgr.Get(ctx, "k"); err != nil {
			expired = true
			break
		}
	}
	if !expired {
		t.Fatal("FixedTTL entry stayed alive despite exceeding TTL from FetchedAt")
	}
}

func TestListCache_ParticipatesInBudget(t *testing.T) {
	ctx := context.Background()
	drv := memory.NewDriver()
	for i := 0; i < 5; i++ {
		_, _ = drv.Put(ctx, "items/key-"+string(rune('a'+i)), []byte("x"), "")
	}
	budget := NewBudget(10000)
	lc := NewListCache(drv, ListConfig{
		TTL:      time.Minute,
		FixedTTL: true,
		Budget:   budget,
	})
	defer lc.Close()

	if _, _, err := lc.ListPage(ctx, "items/", storage.ListOptions{Limit: 10}); err != nil {
		t.Fatalf("ListPage: %v", err)
	}
	if budget.Used() <= 0 {
		t.Fatalf("expected ListCache to charge Budget, got used=%d", budget.Used())
	}
	lc.Close()
	if budget.Used() != 0 {
		t.Fatalf("expected ListCache.Close() to release Budget, got used=%d", budget.Used())
	}
}
