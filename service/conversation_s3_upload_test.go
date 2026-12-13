package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildS3ObjectKeyUsesPrefixJobDirAndFileName(t *testing.T) {
	key := buildS3ObjectKey("/exports/conversation/", "session_jsonl-20260528T010203-abcdef12", "manifest.json")

	require.Equal(t, "exports/conversation/session_jsonl-20260528T010203-abcdef12/manifest.json", key)
}

func TestBuildConversationExportS3ShardTargetsSkipsManifest(t *testing.T) {
	outputDir := filepath.Join(t.TempDir(), "api_hijack_jsonl-20260528T010203-abcdef12")
	job := &model.ConversationExportJob{OutputDirectory: outputDir}

	targets := buildConversationExportS3ShardTargets("/exports/conversation/", time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC), job, []TopManifestShard{
		{File: "conversation-logs-api-auto-20260528T010203-abcdef12-shard0001.jsonl.gz"},
	})

	require.Len(t, targets, 1)
	require.Equal(t, "conversation-logs-api-auto-20260528T010203-abcdef12-shard0001.jsonl.gz", targets[0].FileName)
	require.Equal(t, "exports/conversation/20261208/api_hijack_jsonl-20260528T010203-abcdef12/conversation-logs-api-auto-20260528T010203-abcdef12-shard0001.jsonl.gz", targets[0].ObjectKey)
	require.NotContains(t, targets[0].ObjectKey, "manifest.json")
}

func TestDailyS3ExportPrefixAtBeijingMidnight(t *testing.T) {
	midnight := time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)
	require.Equal(t, "20261207", dailyS3ExportPrefix("", false, midnight.Add(-time.Nanosecond)))
	require.Equal(t, "20261208", dailyS3ExportPrefix("", false, midnight))
	require.Equal(t, "exports/conversations/20261208/part", dailyS3ExportPrefix("/exports/conversations/", true, midnight))
}

func TestUploadS3ObjectFromFileUsesPathStyleForLocalEndpoint(t *testing.T) {
	var gotPath string
	var gotBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		require.Equal(t, http.MethodPut, r.Method)
		require.NotEmpty(t, r.Header.Get("Authorization"))
		require.NotEmpty(t, r.Header.Get("x-amz-content-sha256"))
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		gotBody = string(body)
		w.Header().Set("ETag", `"etag-test"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	dir := t.TempDir()
	localPath := filepath.Join(dir, "artifact.txt")
	require.NoError(t, os.WriteFile(localPath, []byte("payload"), 0o644))

	result, err := uploadS3ObjectFromFile(context.Background(), server.Client(), conversation_log_setting.S3Setting{
		Enabled:   true,
		Endpoint:  server.URL,
		Region:    "ap-southeast-1",
		Bucket:    "temporary-3",
		AccessKey: "ak",
		SecretKey: "sk",
	}, localPath, "prefix/job/artifact.txt", nil)

	require.NoError(t, err)
	require.Equal(t, "/temporary-3/prefix/job/artifact.txt", gotPath)
	require.Equal(t, "payload", gotBody)
	require.Equal(t, "etag-test", result.ETag)
	require.EqualValues(t, 7, result.FileSize)
	require.Len(t, result.ContentSHA256, 64)
	require.False(t, strings.Contains(result.ContentSHA256, "payload"))
}

func TestUploadS3ObjectFromFileUsesMultipartAboveThreshold(t *testing.T) {
	oldThreshold := s3SinglePutThresholdBytes
	s3SinglePutThresholdBytes = 1 << 20
	defer func() { s3SinglePutThresholdBytes = oldThreshold }()

	var initiated bool
	var uploadedPart bool
	var completed bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NotEmpty(t, r.Header.Get("Authorization"))
		switch {
		case r.Method == http.MethodPost && r.URL.RawQuery == "uploads=":
			initiated = true
			require.Equal(t, "/temporary-3/prefix/job/large.bin", r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "1" && r.URL.Query().Get("uploadId") == "upload-1":
			uploadedPart = true
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.Len(t, body, 2<<20)
			w.Header().Set("ETag", `"part-etag"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Query().Get("uploadId") == "upload-1":
			completed = true
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.Contains(t, string(body), `<PartNumber>1</PartNumber>`)
			require.Contains(t, string(body), `<ETag>&#34;part-etag&#34;</ETag>`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<CompleteMultipartUploadResult><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`))
		default:
			t.Fatalf("unexpected S3 request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	localPath := filepath.Join(dir, "large.bin")
	require.NoError(t, os.WriteFile(localPath, []byte(strings.Repeat("x", 2<<20)), 0o644))

	var progressCalls int
	result, err := uploadS3ObjectFromFile(context.Background(), server.Client(), conversation_log_setting.S3Setting{
		Enabled:   true,
		Endpoint:  server.URL,
		Region:    "ap-southeast-1",
		Bucket:    "temporary-3",
		AccessKey: "ak",
		SecretKey: "sk",
	}, localPath, "prefix/job/large.bin", func(uploadedBytes, totalBytes int64, partNumber, totalParts int) {
		progressCalls++
		require.EqualValues(t, 2<<20, uploadedBytes)
		require.EqualValues(t, 2<<20, totalBytes)
		require.Equal(t, 1, partNumber)
		require.Equal(t, 1, totalParts)
	})

	require.NoError(t, err)
	require.True(t, initiated)
	require.True(t, uploadedPart)
	require.True(t, completed)
	require.Equal(t, "complete-etag", result.ETag)
	require.EqualValues(t, 2<<20, result.FileSize)
	require.Len(t, result.ContentSHA256, 64)
	require.Equal(t, 1, progressCalls)
}

func TestConversationS3ConnectionWritesAndDeletesProbeObject(t *testing.T) {
	var putPath string
	var deletePath string
	var putBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NotEmpty(t, r.Header.Get("Authorization"))
		switch r.Method {
		case http.MethodPut:
			putPath = r.URL.Path
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			putBody = string(body)
			w.Header().Set("ETag", `"probe-etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			deletePath = r.URL.Path
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected S3 request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	result, err := TestConversationS3Connection(context.Background(), conversation_log_setting.S3Setting{
		Enabled:   true,
		Endpoint:  server.URL,
		Region:    "ap-southeast-1",
		Bucket:    "temporary-3",
		AccessKey: "ak",
		SecretKey: "sk",
		Prefix:    "prefix",
	})

	require.NoError(t, err)
	require.Equal(t, "path", result.AddressingStyle)
	require.Equal(t, "probe-etag", result.ETag)
	require.Contains(t, result.ObjectKey, "prefix/connection-test/new-api-s3-test-")
	require.Equal(t, "/temporary-3/"+result.ObjectKey, putPath)
	require.Equal(t, putPath, deletePath)
	require.Contains(t, putBody, "connection test")
	require.Empty(t, result.CleanupError)
}

// Run the real export path: no destination may make the source deletable until
// every enabled destination has received every shard.
func TestConversationS3MultiTargetExportCommit(t *testing.T) {
	for _, failedBucket := range []string{"", "primary", "secondary", "cancel-during-upload", "cancel-before-start"} {
		t.Run("failed="+failedBucket, func(t *testing.T) {
			setupConversationExportJobTestDB(t)
			old := conversation_log_setting.GetSetting()
			oldS3, err := common.Marshal(old.S3)
			require.NoError(t, err)
			t.Cleanup(func() {
				updateConversationLogTestSettings(t, map[string]string{
					"s3":                               string(oldS3),
					"api_hijack_enforce_session_rules": fmt.Sprint(old.APIHijackEnforceSessionRules),
					"max_storage_gb":                   fmt.Sprint(old.MaxStorageGB),
					"retention_days":                   fmt.Sprint(old.RetentionDays),
					"retention_delete_unexported":      fmt.Sprint(old.RetentionDeleteUnexported),
					"capacity_delete_unexported":       fmt.Sprint(old.CapacityDeleteUnexported),
				})
			})
			var mu sync.Mutex
			bodies := make(map[string]map[string][]byte)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)
				if len(parts) != 2 || r.Method != http.MethodPut {
					w.WriteHeader(400)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					w.WriteHeader(500)
					return
				}
				bucket := parts[0]
				if bucket == failedBucket {
					http.Error(w, "unavailable", 503)
					return
				}
				mu.Lock()
				if bodies[bucket] == nil {
					bodies[bucket] = make(map[string][]byte)
				}
				bodies[bucket][parts[1]] = body
				mu.Unlock()
				if failedBucket == "cancel-during-upload" {
					if err := model.MarkConversationExportJobCancelled("multi-target"); err != nil {
						http.Error(w, "test cancellation failed", 500)
						return
					}
				}
				w.Header().Set("ETag", "test")
			}))
			defer server.Close()
			setting := conversation_log_setting.S3Setting{
				Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "primary",
				AccessKey: "test-ak", SecretKey: "test-sk", Prefix: "exports", UploadConcurrency: 2,
				DeleteLocalAfterUpload: true,
				AdditionalTargets: []conversation_log_setting.S3TargetSetting{
					{Name: "replica", Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "secondary", AccessKey: "test-ak", SecretKey: "test-sk", Prefix: "exports"},
					{Name: "disabled incomplete draft", Enabled: false},
				},
			}
			raw, err := common.Marshal(setting)
			require.NoError(t, err)
			updateConversationLogTestSettings(t, map[string]string{"s3": string(raw), "api_hijack_enforce_session_rules": "false"})
			for i, record := range []struct{ path, format, request, response string }{
				{"/v1/responses", "openai_responses", `{"model":"gpt-5","input":"hi"}`, `{"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}],"usage":{"total_tokens":3}}`},
				{"/v1/messages", "claude", `{"model":"claude","messages":[{"role":"user","content":"hi"}]}`, `{"content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`},
				{"/v1beta/models/gemini-test:generateContent", "gemini", `{"contents":[{"parts":[{"text":"hello"}]}]}`, `{"candidates":[{"content":{"parts":[{"text":"gemini-reply"}]}}]}`},
			} {
				require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
					CreatedAt: 1710000000 + int64(i), SessionId: fmt.Sprintf("s%d", i),
					ModelName: "test-model", Provider: providerForRelayFormat(types.RelayFormat(record.format)), RequestPath: record.path, RelayFormat: record.format,
					RequestBody: record.request, ResponseBody: record.response,
					RequestTime: 1710000000 + int64(i), ResponseTime: 1710000001 + int64(i),
					ValidationStatus: ConversationValidationValid,
				}))
			}
			job := &model.ConversationExportJob{
				JobId: "multi-target", Mode: conversation_log_setting.ExportModeAPIHijackJSONL,
				CreatedAt: 1710000000, Trigger: "auto", Status: model.ConversationExportJobStatusRunning,
				OutputDirectory: filepath.Join(t.TempDir(), "export"), ShardTargetBytes: 1 << 20, ShardMaxBytes: 1 << 20,
				S3Upload: true, LocalExportDisabled: true, DeleteAfterExport: true,
			}
			require.NoError(t, model.CreateConversationExportJob(job))
			if failedBucket == "cancel-before-start" {
				require.NoError(t, model.MarkConversationExportJobCancelled(job.JobId))
			}
			err = executeExportJob(context.Background(), job)
			var rows []*model.ConversationLog
			require.NoError(t, model.LOG_DB.Find(&rows).Error)
			var logs []*model.ConversationS3UploadLog
			require.NoError(t, model.LOG_DB.Find(&logs).Error)
			if failedBucket == "" {
				require.NoError(t, err)
				assert.Empty(t, rows)
				assert.NoDirExists(t, job.OutputDirectory)
				require.Len(t, bodies["primary"], 3)
				assert.Equal(t, bodies["primary"], bodies["secondary"])
				var compressed int64
				foundGemini := false
				for key, body := range bodies["primary"] {
					compressed += int64(len(body))

					zr, err := gzip.NewReader(bytes.NewReader(body))
					require.NoError(t, err)
					data, err := io.ReadAll(zr)
					require.NoError(t, err)
					require.NoError(t, zr.Close())
					var record StrictAPIRecord
					require.NoError(t, common.Unmarshal(bytes.TrimSpace(data), &record))
					if record.Provider == "google" {
						assert.Contains(t, record.ResponseBody, "gemini-reply")
						foundGemini = true
					}
					assert.Regexp(t, `^exports/[0-9]{8}/export/[^/]+$`, key)
				}
				require.True(t, foundGemini)
				// Compare actual gzip bodies with the dashboard, including the
				// midnight case where object and job finish days differ.
				finishJob(job.JobId, model.ConversationExportJobStatusCompleted, "")
				require.NoError(t, model.LOG_DB.Create(&model.ConversationDailyVolume{CaptureSince: job.CreatedAt}).Error)
				stats, err := model.GetConversationDailyStats(t.Context(), common.GetTimestamp(), 2)
				require.NoError(t, err)
				require.Len(t, stats.Days, 2)
				today, yesterday := stats.Days[0], stats.Days[1]
				assert.EqualValues(t, 3, today.BackupRecords+yesterday.BackupRecords)
				assert.Equal(t, compressed, today.BackupBytes+yesterday.BackupBytes)
				assert.Equal(t, 2*compressed, today.BucketBytes+yesterday.BucketBytes)
				assert.EqualValues(t, 6, today.BucketObjects+yesterday.BucketObjects)
				require.Len(t, logs, 6)
				for _, log := range logs {
					assert.Equal(t, model.ConversationS3UploadStatusSucceeded, log.Status)
				}
			} else {
				require.Error(t, err)
				if strings.HasPrefix(failedBucket, "cancel-") {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					assert.Contains(t, err.Error(), failedBucket)
				}
				require.Len(t, rows, 3)
				for _, row := range rows {
					assert.Zero(t, row.ExportedAt)
					assert.Empty(t, row.ExportBatchId)
				}
				if failedBucket == "cancel-before-start" {
					assert.Empty(t, logs)
					assert.Empty(t, bodies)
					assert.NoDirExists(t, job.OutputDirectory)
					return
				}
				assert.FileExists(t, filepath.Join(job.OutputDirectory, "manifest.json"))
				shards, err := filepath.Glob(filepath.Join(job.OutputDirectory, "*.jsonl.gz"))
				require.NoError(t, err)
				assert.Len(t, shards, 3)
				// Simulate a process restart before the worker finalizes its status.
				// Startup must mark the orphan failed without reclaiming S3 output.
				CleanupOrphanedExportJobs()
				fresh, err := model.GetConversationExportJobByJobID(job.JobId)
				require.NoError(t, err)
				assert.Equal(t, model.ConversationExportJobStatusFailed, fresh.Status)
				assert.Equal(t, job.OutputDirectory, fresh.OutputDirectory)
				assert.Equal(t, filepath.Join(job.OutputDirectory, "manifest.json"), fresh.ManifestPath)
				for _, shard := range shards {
					assert.FileExists(t, shard, "startup cleanup must preserve failed S3 artifacts")
				}
				// Failed/cancelled multi-bucket backups remain safe through both
				// age and capacity cleanup, even after restart. Simulated logical
				// bytes exercise the GiB limit without large test payloads.
				updateConversationLogTestSettings(t, map[string]string{
					"max_storage_gb": "1", "retention_days": "1",
					"retention_delete_unexported": "false", "capacity_delete_unexported": "false",
				})
				require.NoError(t, model.LOG_DB.Model(&model.ConversationLog{}).Where("id > ?", 0).Update("storage_bytes", int64(1<<30)).Error)
				model.InvalidateConversationLogStatsCache()
				cleanupConversationLogs(context.Background())
				var remaining []*model.ConversationLog
				require.NoError(t, model.LOG_DB.Find(&remaining).Error)
				require.Len(t, remaining, 3)
				for _, row := range remaining {
					assert.Zero(t, row.ExportedAt)
				}
				assert.True(t, BuildConversationLogCapacityStatus(conversation_log_setting.GetSetting()).CapturePaused)
				for _, shard := range shards {
					assert.FileExists(t, shard)
				}
				healthy := "primary"
				if failedBucket == healthy {
					healthy = "secondary"
				}
				assert.Len(t, bodies[healthy], 3)
				var healthySuccess int
				for _, log := range logs {
					assert.Equal(t, server.URL, log.Endpoint)
					if log.Bucket == healthy && log.Status == model.ConversationS3UploadStatusSucceeded {
						healthySuccess++
					}
				}
				assert.Equal(t, 3, healthySuccess)
			}
		})
	}
}

func TestConversationS3FanoutConcurrencyAndCancellation(t *testing.T) {
	for _, cancelJob := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelJob), func(t *testing.T) {
			setupRotationTestDB(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var active, peak atomic.Int32
			reached := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := active.Add(1)
				defer active.Add(-1)
				for {
					prior := peak.Load()
					if prior >= n || peak.CompareAndSwap(prior, n) {
						break
					}
				}
				if n == 4 {
					once.Do(func() { close(reached) })
				}
				select {
				case <-release:
				case <-r.Context().Done():
				}
				w.Header().Set("ETag", "test")
			}))
			defer server.Close()
			defer close(release)
			setting := conversation_log_setting.S3Setting{
				Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "primary", AccessKey: "ak", SecretKey: "sk", UploadConcurrency: 2,
				AdditionalTargets: []conversation_log_setting.S3TargetSetting{
					{Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "secondary", AccessKey: "ak", SecretKey: "sk"},
				},
			}
			job := newRotationTestJob(t.TempDir())
			uploader, err := newConversationExportS3Fanout(ctx, job, setting, func() int { return setting.UploadConcurrency })
			require.NoError(t, err)
			defer uploader.CancelAndWait()
			// Both the primary and additional destinations are immutable snapshots.
			setting.Bucket = "changed"
			setting.AdditionalTargets[0].Bucket = "changed"
			for i := 1; i <= 4; i++ {
				require.NoError(t, os.WriteFile(filepath.Join(job.OutputDirectory, fmt.Sprintf("shard-%d.gz", i)), []byte("payload"), 0600))
			}
			done := make(chan error, 1)
			go func() {
				for i := 1; i <= 4; i++ {
					if err := uploader.SubmitShard(ctx, TopManifestShard{Index: i, File: fmt.Sprintf("shard-%d.gz", i)}); err != nil {
						done <- err
						return
					}
				}
				done <- uploader.Wait(ctx)
			}()
			select {
			case <-reached:
			case <-time.After(5 * time.Second):
				t.Fatal("uploads did not reach configured concurrency")
			}
			if cancelJob {
				cancel()
			} else {
				// Release every request without relying on sleeps or throughput timing.
				for range 8 {
					release <- struct{}{}
				}
			}
			select {
			case err := <-done:
				if cancelJob {
					require.Error(t, err)
					assert.True(t, errors.Is(err, context.Canceled))
				} else {
					require.NoError(t, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("fanout did not finish")
			}
			assert.Equal(t, int32(4), peak.Load())
			var logs []*model.ConversationS3UploadLog
			require.NoError(t, model.LOG_DB.Find(&logs).Error)
			if !cancelJob {
				require.Len(t, logs, 8)
			}
			for _, log := range logs {
				assert.Contains(t, []string{"primary", "secondary"}, log.Bucket)
			}
		})
	}
}

func TestConversationS3LiveConcurrencyAndProgress(t *testing.T) {
	setupConversationExportJobTestDB(t)
	old := conversation_log_setting.GetSetting().S3
	save := func(s conversation_log_setting.S3Setting) {
		data, err := common.Marshal(s)
		require.NoError(t, err)
		common.OptionMapRWMutex.Lock()
		defer common.OptionMapRWMutex.Unlock()
		updateConversationLogTestSettings(t, map[string]string{"s3": string(data)})
	}
	t.Cleanup(func() { save(old) })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	started := make(chan string, 5)
	release := map[string]chan struct{}{}
	for i := 1; i <= 5; i++ {
		release[fmt.Sprintf("shard-%d.gz", i)] = make(chan struct{})
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasPrefix(r.URL.Path, "/slow/") {
			name := filepath.Base(r.URL.Path)
			started <- name
			select {
			case <-release[name]:
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			}
		} else {
			assert.True(t, strings.HasPrefix(r.URL.Path, "/fast/"), "running job changed destination")
		}
		w.Header().Set("ETag", "ok")
	}))
	defer server.Close()
	s := conversation_log_setting.S3Setting{
		Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "slow", AccessKey: "ak", SecretKey: "sk", UploadConcurrency: 1,
		AdditionalTargets: []conversation_log_setting.S3TargetSetting{{Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "fast", AccessKey: "ak", SecretKey: "sk"}},
	}
	save(s)
	job := newRotationTestJob(t.TempDir())
	job.Status = model.ConversationExportJobStatusRunning
	require.NoError(t, model.CreateConversationExportJob(job))
	f, err := newConversationExportS3Fanout(ctx, job, s, conversation_log_setting.CurrentS3UploadConcurrency)
	require.NoError(t, err)
	defer f.CancelAndWait()
	for i := 1; i <= 5; i++ {
		file := fmt.Sprintf("shard-%d.gz", i)
		require.NoError(t, os.WriteFile(filepath.Join(job.OutputDirectory, file), []byte("payload"), 0600))
		require.NoError(t, f.SubmitShard(ctx, TopManifestShard{Index: i, File: file}))
	}
	done := make(chan error, 1)
	go func() { done <- f.Wait(ctx) }()
	next := func() string {
		select {
		case name := <-started:
			return name
		case err := <-done:
			t.Fatalf("premature completion: %v", err)
		case <-ctx.Done():
			t.Fatal("upload did not start")
		}
		return ""
	}
	require.Equal(t, "shard-1.gz", next())
	// One blocked bucket must neither throttle the other bucket nor
	// advertise a queued file as uploading, even after Wait has started.
	onlyFirst := func() bool {
		row, err := model.GetConversationExportJobByJobID(job.JobId)
		return err == nil && strings.Contains(row.Progress, "shard-1.gz [slow]")
	}
	require.Eventually(t, func() bool {
		var n int64
		return model.LOG_DB.Model(&model.ConversationS3UploadLog{}).Where("bucket = ? AND status = ?", "fast", "succeeded").Count(&n).Error == nil && n == 5 && onlyFirst()
	}, 5*time.Second, 10*time.Millisecond)
	s.Bucket = "new-bucket"
	s.UploadConcurrency = 3
	save(s)
	require.ElementsMatch(t, []string{"shard-2.gz", "shard-3.gz"}, []string{next(), next()})
	s.UploadConcurrency = 1
	save(s)
	close(release["shard-2.gz"])
	close(release["shard-3.gz"])
	require.Eventually(t, onlyFirst, 5*time.Second, 10*time.Millisecond)
	close(release["shard-1.gz"])
	for _, name := range []string{"shard-4.gz", "shard-5.gz"} {
		require.Equal(t, name, next())
		close(release[name])
	}
	require.NoError(t, <-done)
	var rows []*model.ConversationS3UploadLog
	require.NoError(t, model.LOG_DB.Find(&rows).Error)
	require.Len(t, rows, 10)
	for _, row := range rows {
		assert.Equal(t, "succeeded", row.Status)
		assert.Contains(t, []string{"fast", "slow"}, row.Bucket)
	}
}

func TestConversationS3FanoutRotationFailureDoesNotBlockHealthyDestination(t *testing.T) {
	setupRotationTestDB(t)
	var puts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Error(w, "rotation scan unavailable", 503)
			return
		}
		puts.Add(1)
		w.Header().Set("ETag", "test")
	}))
	defer server.Close()
	job := newRotationTestJob(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(job.OutputDirectory, "shard.gz"), []byte("payload"), 0600))
	uploader, err := newConversationExportS3Fanout(context.Background(), job, conversation_log_setting.S3Setting{
		Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "primary", AccessKey: "ak", SecretKey: "sk", RotationEnabled: true,
		AdditionalTargets: []conversation_log_setting.S3TargetSetting{
			{Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "secondary", AccessKey: "ak", SecretKey: "sk"},
		},
	}, func() int { return 1 })
	require.NoError(t, err)
	defer uploader.CancelAndWait()
	require.NoError(t, uploader.SubmitShard(context.Background(), TopManifestShard{Index: 1, File: "shard.gz"}))
	require.ErrorContains(t, uploader.Wait(context.Background()), "primary")
	assert.Equal(t, int32(1), puts.Load())
}
