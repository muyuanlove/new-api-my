package conversation_log_setting

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetSettingClampsS3UploadConcurrency(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	conversationLogSetting.S3.UploadConcurrency = 0
	require.Equal(t, 4, GetSetting().S3.UploadConcurrency)

	conversationLogSetting.S3.UploadConcurrency = 32
	require.Equal(t, 32, GetSetting().S3.UploadConcurrency)

	conversationLogSetting.S3.UploadConcurrency = 33
	require.Equal(t, 4, GetSetting().S3.UploadConcurrency)

	min, max := S3UploadConcurrencyBounds()
	require.Equal(t, 1, min)
	require.Equal(t, 32, max)
}

func TestGetSettingDefaultsLocalExportEnabled(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	require.True(t, GetSetting().LocalExportEnabled)
}

func TestGetSettingDefaultsDeleteLocalAfterUpload(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	require.True(t, GetSetting().S3.DeleteLocalAfterUpload)
}

func TestGetSettingDefaultsExportCompressionAndAsyncWrite(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	setting := GetSetting()
	// Compression workers/queue default to a CPU-adaptive value, so assert against
	// the same helper rather than a fixed count.
	require.Equal(t, defaultCompressionWorkers(), setting.ExportCompressionWorkers)
	require.Equal(t, defaultCompressionQueueSize(), setting.ExportCompressionQueueSize)
	require.GreaterOrEqual(t, setting.ExportCompressionWorkers, 1)
	require.LessOrEqual(t, setting.ExportCompressionWorkers, 128)
	require.Equal(t, 1, setting.ExportCompressionLevel)
	require.EqualValues(t, defaultScanBatchMaxBytes(), setting.ExportScanBatchMaxBytes)
	require.GreaterOrEqual(t, setting.ExportScanBatchMaxBytes, int64(64)<<20)
	require.LessOrEqual(t, setting.ExportScanBatchMaxBytes, int64(2)<<30)
	require.True(t, setting.AsyncWriteEnabled)
	require.Equal(t, 4096, setting.WriteQueueSize)
	require.EqualValues(t, 128<<20, setting.WriteQueueMaxBytes)
	require.Equal(t, 100, setting.WriteBatchSize)
	require.EqualValues(t, 32<<20, setting.WriteBatchMaxBytes)
	require.Equal(t, 1000, setting.WriteFlushIntervalMs)
	require.Equal(t, 0, setting.CapturePauseDiskUsedGB)
	require.Equal(t, "/", setting.CapturePauseDiskPath)
}

func TestGetSettingDefaultsAndClampsAutoVacuumFull(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	// Defaults.
	setting := GetSetting()
	require.False(t, setting.AutoVacuumFullEnabled)
	require.Equal(t, 2.0, setting.AutoVacuumFullMinBloatRatio)
	require.Equal(t, 24, setting.AutoVacuumFullIntervalHours)
	require.EqualValues(t, 50<<30, setting.AutoVacuumFullMaxTableBytes)

	// Out-of-range values fall back to defaults.
	conversationLogSetting.AutoVacuumFullMinBloatRatio = 0.1
	conversationLogSetting.AutoVacuumFullIntervalHours = 0
	setting = GetSetting()
	require.Equal(t, 2.0, setting.AutoVacuumFullMinBloatRatio)
	require.Equal(t, 24, setting.AutoVacuumFullIntervalHours)

	conversationLogSetting.AutoVacuumFullMinBloatRatio = 1000
	conversationLogSetting.AutoVacuumFullIntervalHours = 10000
	setting = GetSetting()
	require.Equal(t, 2.0, setting.AutoVacuumFullMinBloatRatio)
	require.Equal(t, 24, setting.AutoVacuumFullIntervalHours)

	// In-range values are preserved.
	conversationLogSetting.AutoVacuumFullMinBloatRatio = 5
	conversationLogSetting.AutoVacuumFullIntervalHours = 6
	setting = GetSetting()
	require.Equal(t, 5.0, setting.AutoVacuumFullMinBloatRatio)
	require.Equal(t, 6, setting.AutoVacuumFullIntervalHours)
}

func TestGetSettingClampsExportCompressionAndAsyncWrite(t *testing.T) {
	previous := conversationLogSetting
	t.Cleanup(func() {
		conversationLogSetting = previous
	})

	conversationLogSetting.ExportCompressionWorkers = 200
	conversationLogSetting.ExportCompressionQueueSize = 300
	conversationLogSetting.ExportCompressionLevel = 10
	conversationLogSetting.ExportScanBatchMaxBytes = 0
	conversationLogSetting.WriteQueueSize = 0
	conversationLogSetting.WriteQueueMaxBytes = 0
	conversationLogSetting.WriteBatchSize = 0
	conversationLogSetting.WriteBatchMaxBytes = 0
	conversationLogSetting.WriteFlushIntervalMs = 31_000
	conversationLogSetting.CapturePauseDiskUsedGB = -1
	conversationLogSetting.CapturePauseDiskPath = ""

	setting := GetSetting()
	// Out-of-range worker/queue values fall back to the CPU-adaptive default.
	require.Equal(t, defaultCompressionWorkers(), setting.ExportCompressionWorkers)
	require.Equal(t, defaultCompressionQueueSize(), setting.ExportCompressionQueueSize)
	require.Equal(t, 1, setting.ExportCompressionLevel)
	require.EqualValues(t, defaultScanBatchMaxBytes(), setting.ExportScanBatchMaxBytes)
	require.Equal(t, 4096, setting.WriteQueueSize)
	require.EqualValues(t, 128<<20, setting.WriteQueueMaxBytes)
	require.Equal(t, 100, setting.WriteBatchSize)
	require.EqualValues(t, 32<<20, setting.WriteBatchMaxBytes)
	require.Equal(t, 1000, setting.WriteFlushIntervalMs)
	require.Equal(t, 0, setting.CapturePauseDiskUsedGB)
	require.Equal(t, "/", setting.CapturePauseDiskPath)

	minWorkers, maxWorkers := ExportCompressionWorkersBounds()
	require.Equal(t, 1, minWorkers)
	require.Equal(t, 128, maxWorkers)
	minLevel, maxLevel := ExportCompressionLevelBounds()
	require.Equal(t, -2, minLevel)
	require.Equal(t, 9, maxLevel)
	minPauseGB, maxPauseGB := CapturePauseDiskUsedGBBounds()
	require.Equal(t, 0, minPauseGB)
	require.Equal(t, 1048576, maxPauseGB)
	minScanBytes, maxScanBytes := ExportScanBatchBytesBounds()
	require.EqualValues(t, 1<<20, minScanBytes)
	require.EqualValues(t, 4<<30, maxScanBytes)
	minWriteBytes, maxWriteBytes := WriteMemoryBytesBounds()
	require.EqualValues(t, 1<<20, minWriteBytes)
	require.EqualValues(t, 4<<30, maxWriteBytes)
}

func TestS3SettingsValidationAndLegacySnapshots(t *testing.T) {
	var legacy S3Setting
	require.NoError(t, common.Unmarshal([]byte(`{"enabled":true,"endpoint":"https://s3.example.test","region":"test","bucket":"primary","access_key":"ak","secret_key":"sk"}`), &legacy))
	require.Len(t, legacy.Destinations(), 1)
	replica := S3TargetSetting{Enabled: true, Endpoint: legacy.Endpoint, Region: legacy.Region, Bucket: "replica", AccessKey: "ak", SecretKey: "sk"}
	for _, tc := range []struct {
		name      string
		change    func(*S3Setting)
		wantError string
	}{
		{"disabled draft", func(s *S3Setting) { s.AdditionalTargets = []S3TargetSetting{{Name: "draft"}} }, ""},
		{"required replica credentials", func(s *S3Setting) {
			replica := replica
			replica.SecretKey = ""
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "secret_key"},
		{"required even with master off", func(s *S3Setting) {
			s.Enabled = false
			replica := replica
			replica.Endpoint = ""
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "endpoint"},
		{"duplicate normalized destination", func(s *S3Setting) {
			replica := replica
			replica.Bucket = s.Bucket
			replica.Endpoint = "https://S3.EXAMPLE.TEST:443/"
			replica.Prefix = "/a/../"
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "duplicates"},
		{"distinct prefix", func(s *S3Setting) {
			replica := replica
			replica.Bucket = s.Bucket
			replica.Prefix = "other"
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, ""},
		{"overlapping rotation directories", func(s *S3Setting) {
			s.Prefix, s.RotationEnabled = "exports/backup", true
			replica := replica
			replica.Bucket, replica.Prefix, replica.RotationEnabled = s.Bucket, "exports/backup-2", true
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "overlaps"},
		{"overlapping rotation reverse order", func(s *S3Setting) {
			s.Prefix, s.RotationEnabled = "exports/backup-3", true
			replica := replica
			replica.Bucket, replica.Prefix, replica.RotationEnabled = s.Bucket, "exports/backup", true
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "overlaps"},
		{"distinct rotation namespaces", func(s *S3Setting) {
			s.Prefix, s.RotationEnabled = "backup", true
			replica := replica
			replica.Bucket, replica.Prefix, replica.RotationEnabled = s.Bucket, "backup-mirror", true
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, ""},
		{"independent buckets can use overlapping prefixes", func(s *S3Setting) {
			s.Prefix, s.RotationEnabled = "backup", true
			replica := replica
			replica.Prefix, replica.RotationEnabled = "backup-2", true
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, ""},
		{"too many drafts", func(s *S3Setting) { s.AdditionalTargets = make([]S3TargetSetting, 8) }, "at most 7"},
		{"max drafts", func(s *S3Setting) { s.AdditionalTargets = make([]S3TargetSetting, 7) }, ""},
		{"bad target rotation", func(s *S3Setting) {
			replica := replica
			replica.RotationMaxObjects = -1
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "rotation_max_objects"},
		{"bad endpoint", func(s *S3Setting) {
			replica := replica
			replica.Endpoint = "file:///tmp/test"
			s.AdditionalTargets = []S3TargetSetting{replica}
		}, "endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setting := legacy
			tc.change(&setting)
			raw, err := common.Marshal(setting)
			require.NoError(t, err)
			decoded := legacy
			err = common.Unmarshal(raw, &decoded)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				assert.Equal(t, legacy, decoded, "failed decode must not partially mutate live settings")
			} else {
				require.NoError(t, err)
			}
		})
	}
	previous := conversationLogSetting
	t.Cleanup(func() { conversationLogSetting = previous })
	conversationLogSetting.S3 = legacy
	conversationLogSetting.S3.AdditionalTargets = []S3TargetSetting{replica}
	snapshot := GetSetting().S3
	conversationLogSetting.S3.AdditionalTargets[0].Bucket = "changed"
	assert.Equal(t, "replica", snapshot.AdditionalTargets[0].Bucket)
	snapshot.Enabled = false
	assert.Empty(t, snapshot.Destinations(), "master disables every destination")
}
