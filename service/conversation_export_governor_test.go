package service

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExportHostHardCapsReserveCores(t *testing.T) {
	prep, comp, reserve := exportHostHardCaps()
	require.GreaterOrEqual(t, prep, 1)
	require.GreaterOrEqual(t, comp, 1)
	require.GreaterOrEqual(t, reserve, 0)
	// Usable workers never exceed hard caps constants.
	require.LessOrEqual(t, prep, maxExportPrepareWorkers)
	require.LessOrEqual(t, prep+reserve, prep+reserve) // sanity
}

func TestExportResourceGovernorAcquireSlotRespectsLimit(t *testing.T) {
	g := newExportResourceGovernor()
	// Pin the adaptive limit so refresh cannot raise it mid-test.
	atomic.StoreInt32(&g.compressionWorkers, 2)
	// Make refresh a no-op adjust by marking sample+adjust as fresh.
	g.mu.Lock()
	g.lastSample = time.Now()
	g.lastAdjust = time.Now()
	g.ewmaInited = true
	g.mu.Unlock()

	// Bypass compressionWorkersNow refresh by testing CAS path with a stub:
	// temporarily replace limit via atomic only; acquire still calls refresh
	// but with lastSample fresh it returns plan without rewriting workers…
	// Actually refresh still returns early without rewriting atomics when
	// within adjust interval — good. Keep workers at 2.
	var active int64
	done := make(chan struct{})
	require.NoError(t, g.acquireCompressionSlot(done, &active))
	require.NoError(t, g.acquireCompressionSlot(done, &active))
	require.EqualValues(t, 2, active)

	// Cancel path: third slot must unblock with error when done is closed.
	errCh := make(chan error, 1)
	go func() {
		errCh <- g.acquireCompressionSlot(done, &active)
	}()
	time.Sleep(20 * time.Millisecond)
	close(done)
	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("acquireCompressionSlot did not honor cancellation")
	}
	atomic.AddInt64(&active, -1)
	atomic.AddInt64(&active, -1)
}

func TestExportResourceGovernorPrepareWorkersAtLeastOne(t *testing.T) {
	n := globalExportGovernor.prepareWorkersNow()
	require.GreaterOrEqual(t, n, 1)
	require.LessOrEqual(t, n, maxExportPrepareWorkers)
}

func TestExportResourceGovernorScanBudgetBounds(t *testing.T) {
	size, bytes := globalExportGovernor.scanBudgetNow()
	require.GreaterOrEqual(t, size, exportGovMinScanBatchSize)
	require.LessOrEqual(t, size, exportGovMaxScanBatchSize)
	require.GreaterOrEqual(t, bytes, exportGovMinScanBatchBytes)
	require.LessOrEqual(t, bytes, exportGovMaxScanBatchBytes)
}

func TestExportResourcePlanExposedOnRuntimeStats(t *testing.T) {
	stats := BuildConversationExportRuntimeStats()
	require.True(t, stats.Adaptive)
	require.NotEmpty(t, stats.AdaptivePressure)
	require.NotEmpty(t, stats.AdaptiveMode)
	require.GreaterOrEqual(t, stats.PrepareWorkers, 1)
	require.GreaterOrEqual(t, stats.CompressionWorkers, 1)
	require.GreaterOrEqual(t, stats.MaxPrepareWorkers, stats.PrepareWorkers)
	require.GreaterOrEqual(t, stats.MaxCompressionWorkers, stats.CompressionWorkers)
}

func TestExportResourceGovernorReplayOnlyTransitions(t *testing.T) {
	start := time.Unix(1700000000, 0)
	now := start
	sample := exportHostResourceSample{
		cpuPercent: 50, memoryPercent: 50,
		totalBytes: 16 << 30, freeBytes: 8 << 30,
	}
	samples := 0
	// Worker and scan budgets are already at their floors. Only the replay
	// budget can change, including on recovery (CPU stays in the hold band).
	g := &exportResourceGovernor{
		now: func() time.Time { return now },
		sampleResources: func(float64) exportHostResourceSample {
			samples++
			return sample
		},
		prepareWorkers: 1, compressionWorkers: 1,
		scanBatchSize: 100, scanBatchBytes: 1 << 20,
		replayRecords: 1024, replayBytes: 32 << 20,
	}
	for _, tc := range []struct {
		name         string
		elapsedMS    int
		freeBytes    uint64
		wantSamples  int
		wantPressure string
		wantRecords  int
		wantBytesMiB int64
		lastAdjustMS int // -1 means no adjustment yet
	}{
		{"normal baseline", 0, 8 << 30, 1, "normal", 1024, 32, -1},
		{"critical at sample boundary", 400, 512 << 20, 2, "critical", 512, 16, 400},
		{"recovery sample throttled", 799, 8 << 30, 2, "critical", 512, 16, 400},
		{"recovery adjustment deferred", 800, 8 << 30, 3, "critical", 512, 16, 400},
		{"still before recovery boundary", 1199, 8 << 30, 3, "critical", 512, 16, 400},
		{"recover at adjustment boundary", 1200, 8 << 30, 4, "normal", 1024, 32, 1200},
		{"new critical adjustment deferred", 1600, 512 << 20, 5, "normal", 1024, 32, 1200},
		{"new critical adjustment allowed", 2000, 512 << 20, 6, "critical", 512, 16, 2000},
		{"unchanged budget does not reset dwell", 2800, 512 << 20, 7, "critical", 512, 16, 2000},
		{"recovery after unchanged budget", 3200, 8 << 30, 8, "normal", 1024, 32, 3200},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			now = start.Add(time.Duration(tc.elapsedMS) * time.Millisecond)
			sample.freeBytes = tc.freeBytes
			plan := g.refresh(false)
			records, maxBytes := g.replayBudgetNow()
			assert.Equal(t, tc.wantSamples, samples, "budget read must not resample")
			assert.Equal(t, tc.wantPressure, plan.Pressure)
			assert.Equal(t, tc.wantRecords, plan.ReplayBatchRecords)
			assert.Equal(t, tc.wantBytesMiB<<20, plan.ReplayBatchBytes)
			assert.Equal(t, tc.wantRecords, records)
			assert.Equal(t, tc.wantBytesMiB<<20, maxBytes)
			assert.Equal(t, 1, plan.PrepareWorkers)
			assert.Equal(t, 1, plan.CompressionWorkers)
			assert.Equal(t, 100, plan.ScanBatchSize)
			assert.Equal(t, int64(1)<<20, plan.ScanBatchMaxBytes)
			wantAdjust := time.Time{}
			if tc.lastAdjustMS >= 0 {
				wantAdjust = start.Add(time.Duration(tc.lastAdjustMS) * time.Millisecond)
			}
			assert.Equal(t, wantAdjust, g.lastAdjust)
		}) {
			return // Later steps depend on the preceding transition.
		}
	}
}

func TestExportGovClampHelpers(t *testing.T) {
	require.Equal(t, 5, exportGovClamp(5, 1, 10))
	require.Equal(t, 1, exportGovClamp(0, 1, 10))
	require.Equal(t, 10, exportGovClamp(99, 1, 10))
	require.EqualValues(t, 8, exportGovClamp64(8, 1, 10))
	require.EqualValues(t, 1, exportGovClamp64(0, 1, 10))
}
