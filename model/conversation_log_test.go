package model

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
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
