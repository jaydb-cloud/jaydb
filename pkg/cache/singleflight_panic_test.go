package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/avivklas/jaydb/pkg/storage"
)

type panicDriver struct {
	startedOnce sync.Once
	started     chan struct{}
	release     chan struct{}
}

func (p *panicDriver) Get(ctx context.Context, key string) (*storage.Object, error) {
	p.startedOnce.Do(func() { close(p.started) })
	<-p.release
	panic("boom in storage get")
}

func (p *panicDriver) Put(ctx context.Context, key string, value []byte, expectedETag string) (*storage.Object, error) {
	return nil, nil
}

func (p *panicDriver) Delete(ctx context.Context, key string, expectedETag string) error {
	return nil
}

func (p *panicDriver) List(ctx context.Context, prefix string, opts storage.ListOptions) ([]*storage.KeyMeta, string, error) {
	p.startedOnce.Do(func() { close(p.started) })
	<-p.release
	panic("boom in storage list")
}

func (p *panicDriver) Close() error { return nil }

func TestSingleflightLeaderPanicNotSilencedForFollowers(t *testing.T) {
	drv := &panicDriver{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	mgr := NewManager(drv)

	var wg sync.WaitGroup
	wg.Add(2)

	leaderPanicked := false
	go func() {
		defer wg.Done()
		defer func() {
			if recover() != nil {
				leaderPanicked = true
			}
		}()
		_, _ = mgr.Get(context.Background(), "k1")
	}()

	<-drv.started

	var followerErr error
	var followerObj *storage.Object
	go func() {
		defer wg.Done()
		followerObj, followerErr = mgr.Get(context.Background(), "k1")
	}()

	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadUint64(&mgr.sfHits) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(drv.release)
	wg.Wait()

	if !leaderPanicked {
		t.Fatalf("expected leader to re-panic")
	}
	if followerErr == nil && followerObj == nil {
		t.Fatalf("follower received silent (nil, nil) after leader panic")
	}
}

func TestListCacheSingleflightLeaderPanicNotSilencedForFollowers(t *testing.T) {
	drv := &panicDriver{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	lc := NewListCache(drv, ListConfig{})

	var wg sync.WaitGroup
	wg.Add(2)

	leaderPanicked := false
	go func() {
		defer wg.Done()
		defer func() {
			if recover() != nil {
				leaderPanicked = true
			}
		}()
		_, _, _ = lc.ListPage(context.Background(), "p/", storage.ListOptions{Limit: 10})
	}()

	<-drv.started

	var followerErr error
	go func() {
		defer wg.Done()
		_, _, followerErr = lc.ListPage(context.Background(), "p/", storage.ListOptions{Limit: 10})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadUint64(&lc.sfHits) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(drv.release)
	wg.Wait()

	if !leaderPanicked {
		t.Fatalf("expected leader to re-panic")
	}
	if followerErr == nil {
		t.Fatalf("follower received silent nil error after leader panic")
	}
}
