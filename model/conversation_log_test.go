package model

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Join a snapshot refresh without sleeps so tests can order invalidation,
// query completion and the next admission deterministically.
func waitCapacitySnapshotRefresh(t *testing.T, cache *conversationLogCapacitySnapshotCache) {
	t.Helper()
	cache.mu.Lock()
	done := cache.refreshDone
	cache.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("capacity refresh did not settle")
		}
	}
}

func TestConversationLogCapacitySnapshotFreshnessAndInvalidation(t *testing.T) {
	var cache conversationLogCapacitySnapshotCache
	now := time.Now()
	ttl := 10 * time.Second
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	blocked := func(ctx context.Context) (int64, error) {
		calls.Add(1)
		close(started)
		select {
		case <-release:
			return 1, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	_, available := cache.snapshot(now, ttl, blocked)
	assert.False(t, available, "no snapshot must fail closed")
	<-started
	_, available = cache.snapshot(now, ttl, blocked)
	assert.False(t, available, "in-flight refresh must not wait or permit admission")
	assert.EqualValues(t, 1, calls.Load(), "only one query may run at a time")

	// A cleanup committed after this read started. The read's old low-water
	// result must not reopen admission or repopulate the invalidated snapshot.
	cache.invalidate()
	close(release)
	waitCapacitySnapshotRefresh(t, &cache)
	fresh := func(context.Context) (int64, error) { return 200, nil }
	_, available = cache.snapshot(now, ttl, fresh)
	assert.False(t, available, "pre-invalidation result must be discarded")
	waitCapacitySnapshotRefresh(t, &cache)
	bytes, available := cache.snapshot(now.Add(ttl-time.Nanosecond), ttl, fresh)
	assert.True(t, available)
	assert.EqualValues(t, 200, bytes)

	// Expired snapshots close admission during refresh, even if the old
	// storage value would allow another capture.
	expiredStarted := make(chan struct{})
	expiredRelease := make(chan struct{})
	_, available = cache.snapshot(now.Add(ttl), ttl, func(ctx context.Context) (int64, error) {
		close(expiredStarted)
		select {
		case <-expiredRelease:
			return 300, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	})
	assert.False(t, available, "TTL equality is stale")
	<-expiredStarted
	_, available = cache.snapshot(now.Add(ttl), ttl, fresh)
	assert.False(t, available)
	close(expiredRelease)
	waitCapacitySnapshotRefresh(t, &cache)
	bytes, available = cache.snapshot(now.Add(ttl), ttl, fresh)
	assert.True(t, available)
	assert.EqualValues(t, 300, bytes)
}

func TestConversationLogCapacitySnapshotErrorAndTimeout(t *testing.T) {
	for _, cause := range []string{"query-error", "deadline"} {
		t.Run(cause, func(t *testing.T) {
			var cache conversationLogCapacitySnapshotCache
			var calls atomic.Int32
			load := func(ctx context.Context) (int64, error) {
				calls.Add(1)
				if cause == "deadline" {
					<-ctx.Done()
					// Even a driver returning a value after cancellation must
					// not turn an expired read into an available observation.
					return 999, nil
				}
				return 0, errors.New("statistics unavailable")
			}
			_, available := cache.snapshot(time.Now(), time.Minute, load)
			assert.False(t, available)
			waitCapacitySnapshotRefresh(t, &cache)
			_, available = cache.snapshot(time.Now(), time.Minute, load)
			assert.False(t, available, "error must never imply free capacity")
			assert.EqualValues(t, 1, calls.Load(), "failure backoff prevents per-request SQL retries")

			// Explicit cleanup invalidation bypasses error backoff and permits
			// recovery on the next background observation.
			cache.invalidate()
			_, available = cache.snapshot(time.Now(), time.Minute, func(context.Context) (int64, error) { return 7, nil })
			assert.False(t, available)
			waitCapacitySnapshotRefresh(t, &cache)
			bytes, available := cache.snapshot(time.Now(), time.Minute, load)
			require.True(t, available)
			assert.EqualValues(t, 7, bytes)
		})
	}
}

// Management callers may wait for the same refresh that admission starts, but
// must not make admission wait or bypass freshness and failure protections.
func TestConversationLogCapacityManagementWait(t *testing.T) {
	for _, expired := range []bool{false, true} {
		name := "cold"
		if expired {
			name = "expired"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cache conversationLogCapacitySnapshotCache
				if expired {
					cache.storageBytes = 9
					cache.sampledAt = time.Now().Add(-10 * time.Second)
				}
				release := make(chan struct{})
				var calls atomic.Int32
				load := func(ctx context.Context) (int64, error) {
					calls.Add(1)
					select {
					case <-release:
						return 123, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}
				type result struct {
					bytes     int64
					available bool
				}
				results := make(chan result, 4)
				var waiters sync.WaitGroup
				for range 4 {
					waiters.Go(func() {
						bytes, available := cache.waitSnapshot(context.Background(), 10*time.Second, load)
						results <- result{bytes, available}
					})
				}
				synctest.Wait()
				assert.Empty(t, results, "management must await the first fresh observation")
				assert.EqualValues(t, 1, calls.Load(), "concurrent waiters share one query")
				_, available := cache.snapshot(time.Now(), 10*time.Second, load)
				assert.False(t, available, "admission returns fail closed while SQL is blocked")
				close(release)
				waiters.Wait()
				close(results)
				for got := range results {
					assert.Equal(t, result{123, true}, got)
				}
				bytes, available := cache.waitSnapshot(context.Background(), 10*time.Second, load)
				assert.True(t, available)
				assert.EqualValues(t, 123, bytes)
				assert.EqualValues(t, 1, calls.Load(), "fresh snapshot needs no SQL")
			})
		})
	}
}

func TestConversationLogCapacityManagementFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache conversationLogCapacitySnapshotCache
		var calls atomic.Int32
		load := func(context.Context) (int64, error) { calls.Add(1); return 999, errors.New("statistics unavailable") }
		_, available := cache.waitSnapshot(context.Background(), 10*time.Second, load)
		assert.False(t, available)
		synctest.Wait()
		_, available = cache.waitSnapshot(context.Background(), 10*time.Second, load)
		assert.False(t, available)
		assert.EqualValues(t, 1, calls.Load(), "management cannot bypass failure backoff")
		time.Sleep(time.Second)
		bytes, available := cache.waitSnapshot(context.Background(), 10*time.Second, func(context.Context) (int64, error) { calls.Add(1); return 7, nil })
		assert.True(t, available, "expired backoff allows recovery")
		assert.EqualValues(t, 7, bytes)
		assert.EqualValues(t, 2, calls.Load())
	})
}

func TestConversationLogCapacityManagementCancellation(t *testing.T) {
	for _, cause := range []string{"canceled", "request-deadline", "wait-bound"} {
		t.Run(cause, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cache conversationLogCapacitySnapshotCache
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if cause == "request-deadline" {
					var deadlineCancel context.CancelFunc
					ctx, deadlineCancel = context.WithTimeout(ctx, 50*time.Millisecond)
					defer deadlineCancel()
				}
				release := make(chan struct{})
				var calls atomic.Int32
				// Deliberately ignore the query deadline until released: the waiter must
				// still be bounded even when a driver doesn't promptly honor context.
				load := func(context.Context) (int64, error) { calls.Add(1); <-release; return 42, nil }
				result := make(chan bool, 1)
				start := time.Now()
				go func() { _, available := cache.waitSnapshot(ctx, 10*time.Second, load); result <- available }()
				synctest.Wait()
				assert.Empty(t, result)
				if cause == "canceled" {
					cancel()
				}
				assert.False(t, <-result)
				synctest.Wait() // Settle both independently bounded contexts before releasing SQL.
				if cause == "request-deadline" {
					assert.Equal(t, 50*time.Millisecond, time.Since(start))
				}
				if cause == "wait-bound" {
					assert.Equal(t, 2*time.Second, time.Since(start))
				}
				_, available := cache.snapshot(time.Now(), 10*time.Second, load)
				assert.False(t, available, "abandoned waiter must not open admission")
				assert.EqualValues(t, 1, calls.Load(), "canceling one waiter must not start another refresh")
				close(release)
				synctest.Wait()
				// A canceled management request remains closed even if SQL later succeeds.
				cancel()
				_, available = cache.waitSnapshot(ctx, 10*time.Second, load)
				assert.False(t, available)
				_, available = cache.snapshot(time.Now(), 10*time.Second, load)
				assert.Equal(t, cause != "wait-bound", available, "query timeout discards even a successful driver return")
			})
		})
	}
}

func TestConversationLogCapacityManagementInvalidationAndTTL(t *testing.T) {
	for _, change := range []string{"invalidation", "expired-during-query"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cache conversationLogCapacitySnapshotCache
				release := make(chan struct{})
				var calls atomic.Int32
				load := func(context.Context) (int64, error) {
					if calls.Add(1) == 1 {
						<-release
						return 1, nil
					}
					return 200, nil
				}
				result := make(chan int64, 1)
				go func() {
					bytes, available := cache.waitSnapshot(context.Background(), time.Second, load)
					if !available {
						result <- -1
						return
					}
					result <- bytes
				}()
				synctest.Wait()
				assert.Empty(t, result)
				if change == "invalidation" {
					cache.invalidate()
				} else {
					time.Sleep(time.Second)
				}
				close(release)
				assert.EqualValues(t, 200, <-result, "discard the obsolete read and join a current-generation fresh query")
				assert.EqualValues(t, 2, calls.Load())
			})
		})
	}
}
