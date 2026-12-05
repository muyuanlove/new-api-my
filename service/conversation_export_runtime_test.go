package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildConversationExportRuntimeStatsBasic(t *testing.T) {
	stats := BuildConversationExportRuntimeStats()
	require.GreaterOrEqual(t, stats.NumCPU, 1)
	require.GreaterOrEqual(t, stats.GOMAXPROCS, 1)
	require.GreaterOrEqual(t, stats.PrepareWorkers, 1)
	require.LessOrEqual(t, stats.PrepareWorkers, maxExportPrepareWorkers)
	require.GreaterOrEqual(t, stats.CompressionWorkers, 1)
	require.GreaterOrEqual(t, stats.ScanBatchMaxBytes, int64(1)<<20)
	require.Equal(t, 0, stats.ActiveJobs)
	require.Empty(t, stats.ActiveJobID)

	live := registerExportLiveJob("job-runtime-test")
	require.NotNil(t, live)
	live.setPhase("scanning")
	live.addPrepareActive(3)
	live.observeProgress(100, 40, 1<<20)
	t.Cleanup(func() { unregisterExportLiveJob("job-runtime-test") })

	stats = BuildConversationExportRuntimeStats()
	require.Equal(t, 1, stats.ActiveJobs)
	require.Equal(t, "job-runtime-test", stats.ActiveJobID)
	require.Equal(t, "scanning", stats.ActiveJobPhase)
	require.EqualValues(t, 3, stats.PrepareActive)
	require.EqualValues(t, 100, stats.ScannedRecords)
	require.EqualValues(t, 40, stats.ExportedRecords)
}

func TestExportPrepareWorkersRespectsCap(t *testing.T) {
	n := exportPrepareWorkers()
	require.GreaterOrEqual(t, n, 1)
	require.LessOrEqual(t, n, maxExportPrepareWorkers)
}

func TestExportReplayBatchLimitsScaleWithMemory(t *testing.T) {
	// 1024 / 32 MiB is the static baseline, not the adaptive minimum.
	// Exercise the real governor with fixed resources instead of depending on
	// the test host's load, total RAM or the shared governor's cached EWMA.
	const mib = uint64(1) << 20
	const gib = uint64(1) << 30
	for _, tc := range []struct {
		name        string
		total, free uint64
		cpu, memory float64
		reason      string
		records     int
		bytesMiB    int64
	}{
		{"unknown memory", 0, 0, 20, 0, "headroom_available", 1024, 32},
		{"small host", 16 * gib, 8 * gib, 20, 50, "headroom_available", 1024, 32},
		{"32 GiB tier", 32 * gib, 8 * gib, 20, 50, "headroom_available", 1024, 32},
		{"below 64 GiB tier", 64*gib - 1, 8 * gib, 20, 50, "headroom_available", 1024, 32},
		{"64 GiB tier", 64 * gib, 8 * gib, 20, 50, "headroom_available", 2048, 64},
		{"96 GiB tier", 96 * gib, 8 * gib, 20, 50, "headroom_available", 3072, 96},
		{"128 GiB tier", 128 * gib, 8 * gib, 20, 50, "headroom_available", 4096, 128},
		{"large host capped", 256 * gib, 8 * gib, 20, 50, "headroom_available", 4096, 128},
		{"critical free memory", 16 * gib, 768*mib - 1, 20, 50, "memory_critical", 512, 16},
		{"free memory at emergency boundary", 16 * gib, 768 * mib, 20, 50, "memory_pressure", 768, 24},
		{"free memory below comfort", 16 * gib, 2*gib - 1, 20, 50, "memory_pressure", 768, 24},
		{"free memory at comfort", 16 * gib, 2 * gib, 20, 50, "headroom_available", 1024, 32},
		{"memory hot", 16 * gib, 8 * gib, 20, 86, "memory_pressure", 768, 24},
		{"memory critical", 16 * gib, 8 * gib, 20, 92, "memory_critical", 512, 16},
		{"CPU above target", 16 * gib, 8 * gib, 72, 50, "cpu_above_target", 1024, 32},
		{"CPU hot", 16 * gib, 8 * gib, 85, 50, "cpu_hot", 768, 24},
		{"CPU critical", 16 * gib, 8 * gib, 93, 50, "cpu_critical", 512, 16},
		{"large host high pressure", 128 * gib, 8 * gib, 85, 50, "cpu_hot", 3072, 96},
		{"large host critical pressure", 128 * gib, 8 * gib, 93, 50, "cpu_critical", 2048, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newExportResourceGovernor()
			g.sampleResources = func(float64) exportHostResourceSample {
				return exportHostResourceSample{
					cpuPercent: tc.cpu, memoryPercent: tc.memory,
					freeBytes: tc.free, totalBytes: tc.total,
				}
			}
			// Export jobs force a fresh plan before replaying their first batch.
			plan := g.refresh(true)
			records, maxBytes := g.replayBudgetNow()
			assert.Equal(t, tc.reason, plan.Reason)
			assert.Equal(t, tc.records, records)
			assert.Equal(t, tc.bytesMiB<<20, maxBytes)
		})
	}
}
