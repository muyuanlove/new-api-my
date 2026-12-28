package service

import (
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"

	"github.com/glebarez/sqlite"
	sqlmysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestStreamShardJSONLGzWritesRawJSONL(t *testing.T) {
	dir := t.TempDir()
	jsonlPath := filepath.Join(dir, "data.jsonl")
	data := []byte("{\"session_id\":\"sess_1\"}\n")
	require.NoError(t, os.WriteFile(jsonlPath, data, 0o644))

	dataFile := ShardDataFile{
		Path:              "data.jsonl",
		Kind:              conversationDataKindData,
		RecordCount:       1,
		SourceRecordCount: 1,
		SessionCount:      0,
		UncompressedBytes: int64(len(data)),
		SHA256:            "test-sha",
	}

	gzPath := filepath.Join(dir, "shard.jsonl.gz")
	require.NoError(t, streamShardJSONLGz(gzPath, []shardDataFilePayload{{
		ShardDataFile: dataFile,
		SourcePath:    jsonlPath,
	}}, gzip.BestSpeed))

	require.Equal(t, data, readGzipBytes(t, gzPath))
}

func TestExportJobLocalExportDefaultsToCleanupAfterS3Upload(t *testing.T) {
	settings := conversation_log_setting.ConversationLogSetting{
		LocalExportEnabled: true,
		S3: conversation_log_setting.S3Setting{
			DeleteLocalAfterUpload: true,
		},
	}

	require.False(t, exportJobLocalExportEnabled(ExportJobCreateRequest{S3Upload: true}, settings))

	keepLocal := true
	require.True(t, exportJobLocalExportEnabled(ExportJobCreateRequest{
		S3Upload:           true,
		LocalExportEnabled: &keepLocal,
	}, settings))

	settings.S3.DeleteLocalAfterUpload = false
	require.True(t, exportJobLocalExportEnabled(ExportJobCreateRequest{S3Upload: true}, settings))

	settings.LocalExportEnabled = false
	require.False(t, exportJobLocalExportEnabled(ExportJobCreateRequest{
		S3Upload:           true,
		LocalExportEnabled: &keepLocal,
	}, settings))
}

func TestAutoExportLocalExportDisabledAfterS3Upload(t *testing.T) {
	settings := conversation_log_setting.ConversationLogSetting{
		LocalExportEnabled: true,
		S3: conversation_log_setting.S3Setting{
			Enabled:                true,
			DeleteLocalAfterUpload: true,
		},
	}
	require.False(t, autoExportLocalExportEnabled(settings))

	settings.S3.DeleteLocalAfterUpload = false
	require.True(t, autoExportLocalExportEnabled(settings))

	settings.LocalExportEnabled = false
	require.False(t, autoExportLocalExportEnabled(settings))
}

func TestFlushConversationLogBatchPersistsRows(t *testing.T) {
	setupConversationExportJobTestDB(t)

	flushConversationLogBatch([]*model.ConversationLog{
		{
			CreatedAt:        100,
			RequestId:        "req-1",
			SessionId:        "sess-1",
			Provider:         "openai",
			RequestBody:      `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`,
			ResponseBody:     `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"total_tokens":1}}`,
			RequestTime:      1000,
			ResponseTime:     1100,
			ValidationStatus: ConversationValidationValid,
		},
		{
			CreatedAt:        101,
			RequestId:        "req-2",
			SessionId:        "sess-2",
			Provider:         "openai",
			RequestBody:      `{"model":"gpt-5","messages":[{"role":"user","content":"bye"}]}`,
			ResponseBody:     `{"choices":[{"message":{"role":"assistant","content":"done"}}],"usage":{"total_tokens":1}}`,
			RequestTime:      1200,
			ResponseTime:     1300,
			ValidationStatus: ConversationValidationValid,
		},
	})

	var logs []*model.ConversationLog
	require.NoError(t, model.LOG_DB.Order("id asc").Find(&logs).Error)
	require.Len(t, logs, 2)
	require.Equal(t, "req-1", logs[0].RequestId)
	require.Contains(t, logs[1].ResponseBody, "done")
}

func TestShardWriterStateWritesSingleJSONLGz(t *testing.T) {
	dir := t.TempDir()
	outputDir := filepath.Join(dir, "out")
	tmpDir := filepath.Join(dir, "tmp")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	require.NoError(t, os.MkdirAll(tmpDir, 0o755))

	state := &shardWriterState{
		mode:             "session_jsonl",
		outputDir:        outputDir,
		tmpDir:           tmpDir,
		createdAt:        1710000000,
		shardTargetBytes: 1 << 20,
		shardMaxBytes:    1 << 20,
	}
	// A single-endpoint shard keeps the flat .jsonl.gz form.
	require.NoError(t, state.appendLine(context.Background(), []byte(`{"trajectory_id":"resp1"}`), []int{1, 2}, 1, 100, 110, conversationDataKindResponses))
	require.NoError(t, state.appendLine(context.Background(), []byte(`{"trajectory_id":"resp2"}`), []int{3}, 1, 120, 130, conversationDataKindResponses))
	require.NoError(t, state.closeCurrentShard(context.Background()))
	require.NoError(t, state.waitForShardCompression(context.Background()))

	require.Len(t, state.shards, 1)
	require.True(t, strings.HasSuffix(state.shards[0].File, ".jsonl.gz"))
	data := readGzipBytes(t, filepath.Join(outputDir, state.shards[0].File))
	require.Equal(t, []byte(
		"{\"trajectory_id\":\"resp1\"}\n"+
			"{\"trajectory_id\":\"resp2\"}\n",
	), data)
	require.EqualValues(t, 3, state.shards[0].RecordCount)
	require.EqualValues(t, 2, state.shards[0].SessionCount)
	require.Len(t, state.shards[0].DataFiles, 1)
	require.Equal(t, "responses-data-1.jsonl", state.shards[0].DataFiles[0].Path)
	require.Equal(t, conversationDataKindResponses, state.shards[0].DataFiles[0].Kind)
}

// TestShardWriterStateSplitsEndpointsIntoSeparateShards verifies that records
// of different API entrypoints never share a shard: each kind is sealed into
// its own flat .jsonl.gz shard (no .tar.gz is ever produced), so every shard
// holds exactly one *-data-1.jsonl file.
func TestShardWriterStateSplitsEndpointsIntoSeparateShards(t *testing.T) {
	dir := t.TempDir()
	outputDir := filepath.Join(dir, "out")
	tmpDir := filepath.Join(dir, "tmp")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	require.NoError(t, os.MkdirAll(tmpDir, 0o755))

	state := &shardWriterState{
		mode:             "api_hijack_jsonl",
		outputDir:        outputDir,
		tmpDir:           tmpDir,
		createdAt:        1710000000,
		shardTargetBytes: 1 << 20,
		shardMaxBytes:    1 << 20,
	}
	ctx := context.Background()
	require.NoError(t, state.appendLine(ctx, []byte(`{"id":"resp"}`), []int{1}, 1, 100, 110, conversationDataKindResponses))
	require.NoError(t, state.appendLine(ctx, []byte(`{"id":"msg"}`), []int{2}, 1, 120, 130, conversationDataKindMessages))
	// A second responses record after a kind switch lands in yet another shard.
	require.NoError(t, state.appendLine(ctx, []byte(`{"id":"resp2"}`), []int{3}, 1, 140, 150, conversationDataKindResponses))
	require.NoError(t, state.closeCurrentShard(ctx))
	require.NoError(t, state.waitForShardCompression(ctx))

	// Each kind switch sealed the prior shard: resp / msg / resp2 => 3 shards.
	require.Len(t, state.shards, 3)
	for _, shard := range state.shards {
		require.True(t, strings.HasSuffix(shard.File, ".jsonl.gz"), "every shard must be jsonl.gz, got %s", shard.File)
		require.Len(t, shard.DataFiles, 1, "each shard holds exactly one kind")
	}

	require.Equal(t, "{\"id\":\"resp\"}\n", string(readGzipBytes(t, filepath.Join(outputDir, state.shards[0].File))))
	require.Equal(t, conversationDataKindResponses, state.shards[0].DataFiles[0].Kind)
	require.Equal(t, "{\"id\":\"msg\"}\n", string(readGzipBytes(t, filepath.Join(outputDir, state.shards[1].File))))
	require.Equal(t, conversationDataKindMessages, state.shards[1].DataFiles[0].Kind)
	require.Equal(t, "{\"id\":\"resp2\"}\n", string(readGzipBytes(t, filepath.Join(outputDir, state.shards[2].File))))
	require.Equal(t, conversationDataKindResponses, state.shards[2].DataFiles[0].Kind)
}

// TestReplayAPIHijackKindSpoolGroupsInterleavedKindsContiguously proves the fix
// for the tiny-shard explosion: when records arrive interleaved by kind (the
// natural id-ordered scan order), spooling per kind and replaying kind-by-kind
// must produce contiguous shards (one per kind under the size threshold), not a
// fresh shard on every kind switch.
func TestReplayAPIHijackKindSpoolGroupsInterleavedKindsContiguously(t *testing.T) {
	dir := t.TempDir()
	outputDir := filepath.Join(dir, "out")
	tmpDir := filepath.Join(dir, "tmp")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	require.NoError(t, os.MkdirAll(tmpDir, 0o755))

	state := &shardWriterState{
		mode:             "api_hijack_jsonl",
		outputDir:        outputDir,
		tmpDir:           tmpDir,
		createdAt:        1710000000,
		shardTargetBytes: 1 << 20,
		shardMaxBytes:    1 << 20,
	}
	ctx := context.Background()

	spool, err := newAPIHijackKindSpool(tmpDir)
	require.NoError(t, err)
	defer spool.cleanup()

	// Interleave the two kinds exactly as an id-ordered DB scan would deliver them.
	require.NoError(t, spool.append(conversationDataKindResponses, []byte(`{"id":"resp1"}`), 1, 100, 110))
	require.NoError(t, spool.append(conversationDataKindMessages, []byte(`{"id":"msg1"}`), 2, 120, 130))
	require.NoError(t, spool.append(conversationDataKindResponses, []byte(`{"id":"resp2"}`), 3, 140, 150))
	require.NoError(t, spool.append(conversationDataKindMessages, []byte(`{"id":"msg2"}`), 4, 160, 170))
	require.NoError(t, spool.append(conversationDataKindResponses, []byte(`{"id":"resp3"}`), 5, 180, 190))
	require.NoError(t, spool.flush())

	require.NoError(t, replayAPIHijackKindSpool(ctx, spool, state, nil))
	require.NoError(t, state.waitForShardCompression(ctx))

	// Despite 4 kind switches in scan order, replay yields exactly 2 shards:
	// one responses shard and one messages shard.
	require.Len(t, state.shards, 2)
	for _, shard := range state.shards {
		require.True(t, strings.HasSuffix(shard.File, ".jsonl.gz"), "every shard must be jsonl.gz, got %s", shard.File)
		require.Len(t, shard.DataFiles, 1, "each shard holds exactly one kind")
	}

	require.Equal(t, conversationDataKindResponses, state.shards[0].DataFiles[0].Kind)
	require.Equal(t,
		"{\"id\":\"resp1\"}\n{\"id\":\"resp2\"}\n{\"id\":\"resp3\"}\n",
		string(readGzipBytes(t, filepath.Join(outputDir, state.shards[0].File))),
	)
	require.EqualValues(t, 3, state.shards[0].RecordCount)

	require.Equal(t, conversationDataKindMessages, state.shards[1].DataFiles[0].Kind)
	require.Equal(t,
		"{\"id\":\"msg1\"}\n{\"id\":\"msg2\"}\n",
		string(readGzipBytes(t, filepath.Join(outputDir, state.shards[1].File))),
	)
	require.EqualValues(t, 2, state.shards[1].RecordCount)
}

// TestAPIHijackExportGroupsInterleavedKindsIntoContiguousShards is the
// end-to-end proof of the tiny-shard fix: it seeds a DB with responses and
// messages records INTERLEAVED by id (exactly how the id-ordered scan delivers
// them), runs the real api_hijack export job, and asserts the output is a small
// number of contiguous single-kind shards — not one shard per kind switch.
func TestAPIHijackExportGroupsInterleavedKindsIntoContiguousShards(t *testing.T) {
	setupConversationExportJobTestDB(t)
	now := int64(1710000000)

	respReq := `{"model":"gpt-5","input":"hi"}`
	respResp := `{"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}],"usage":{"total_tokens":3}}`
	msgReq := `{"model":"claude-opus-4-8","messages":[{"role":"user","content":"hi"}]}`
	msgResp := `{"content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`

	// 6 records, kinds interleaved by insertion (id) order: R M R M R M.
	seed := []struct {
		path, relay, req, resp string
	}{
		{"/v1/responses", "openai_responses", respReq, respResp},
		{"/v1/messages", "claude", msgReq, msgResp},
		{"/v1/responses", "openai_responses", respReq, respResp},
		{"/v1/messages", "claude", msgReq, msgResp},
		{"/v1/responses", "openai_responses", respReq, respResp},
		{"/v1/messages", "claude", msgReq, msgResp},
	}
	for i, s := range seed {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt:        now + int64(i),
			SessionId:        "sess_" + strconv.Itoa(i),
			Provider:         "test",
			RequestPath:      s.path,
			RelayFormat:      s.relay,
			RequestBody:      s.req,
			ResponseBody:     s.resp,
			RequestTime:      now + int64(i),
			ResponseTime:     now + int64(i) + 1,
			ValidationStatus: ConversationValidationValid,
		}))
	}

	filter := model.ConversationLogQuery{StartTime: now, EndTime: now + 100}
	filterJSON, err := common.Marshal(filter)
	require.NoError(t, err)
	outputDir := filepath.Join(t.TempDir(), "export")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	job := &model.ConversationExportJob{
		CreatedAt:        now,
		UpdatedAt:        now,
		JobId:            "job-api-interleaved",
		Mode:             conversation_log_setting.ExportModeAPIHijackJSONL,
		FilterJSON:       string(filterJSON),
		ShardTargetBytes: 1 << 30, // large target: each kind collapses to one shard
		ShardMaxBytes:    1 << 30,
		Status:           model.ConversationExportJobStatusRunning,
		OutputDirectory:  outputDir,
		Trigger:          "manual",
	}
	require.NoError(t, model.CreateConversationExportJob(job))

	require.NoError(t, executeExportJob(context.Background(), job))

	fresh, err := model.GetConversationExportJobByJobID(job.JobId)
	require.NoError(t, err)
	require.EqualValues(t, 2, fresh.ShardCount, "interleaved kinds must collapse to one shard per kind")

	// The shard list lives in manifest.json on disk.
	manifestBytes, err := os.ReadFile(filepath.Join(outputDir, "manifest.json"))
	require.NoError(t, err)
	var manifest TopManifest
	require.NoError(t, common.Unmarshal(manifestBytes, &manifest))

	// Exactly 2 shards despite 5 kind switches in scan order.
	require.Len(t, manifest.Shards, 2, "interleaved kinds must collapse to one shard per kind")

	byKind := map[string]TopManifestShard{}
	for _, shard := range manifest.Shards {
		require.True(t, strings.HasSuffix(shard.File, ".jsonl.gz"), "every shard is flat jsonl.gz, got %s", shard.File)
		require.Len(t, shard.DataFiles, 1, "each shard holds exactly one kind")
		byKind[shard.DataFiles[0].Kind] = shard
	}

	respShard, ok := byKind[conversationDataKindResponses]
	require.True(t, ok, "a responses shard must exist")
	require.EqualValues(t, 3, respShard.RecordCount)
	respLines := strings.Count(strings.TrimSpace(string(readGzipBytes(t, filepath.Join(outputDir, respShard.File)))), "\n") + 1
	require.Equal(t, 3, respLines)

	msgShard, ok := byKind[conversationDataKindMessages]
	require.True(t, ok, "a messages shard must exist")
	require.EqualValues(t, 3, msgShard.RecordCount)
}

// TestAPIHijackExportBorrowsCrossSessionToolDefinition drives a full api-hijack
// export through the parallel scan (harvest) and the batched, parallel replay
// (fill) stages, asserting that a record which calls a tool it never declared
// borrows the real definition another session declared in the same batch. This
// pins the byte-level equivalence of the parallelized fill path.
func TestAPIHijackExportBorrowsCrossSessionToolDefinition(t *testing.T) {
	setupConversationExportJobTestDB(t)
	setCrossSessionToolFill(t, true)
	now := int64(1710000000)

	// Session B declares lookup_target_profile with a real schema; session A calls
	// the same tool but never declares it. Both are responses-kind records.
	sessionBRequest := `{
		"model":"gpt-5",
		"messages":[
			{"role":"user","content":"look up abc"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_b","type":"function","function":{"name":"lookup_target_profile","arguments":"{\"target\":\"abc\"}"}}]},
			{"role":"tool","tool_call_id":"call_b","content":"found"},
			{"role":"user","content":"ok"}
		],
		"tools":[{"type":"function","function":{"name":"lookup_target_profile","description":"Looks up a target profile.","parameters":{"type":"object","properties":{"target":{"type":"string","description":"Target id"}},"required":["target"]}}}]
	}`
	sessionARequest := `{
		"model":"gpt-5",
		"messages":[
			{"role":"user","content":"look up def"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup_target_profile","arguments":"{\"target\":\"def\"}"}}]},
			{"role":"tool","tool_call_id":"call_a","content":"found"},
			{"role":"user","content":"great"}
		]
	}`
	resp := `{"choices":[{"message":{"role":"assistant","content":"done"}}],"usage":{"total_tokens":5}}`

	for i, s := range []struct{ session, req string }{
		{"sess_a", sessionARequest},
		{"sess_b", sessionBRequest},
	} {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt:        now + int64(i),
			SessionId:        s.session,
			Provider:         "openai",
			RequestPath:      "/v1/responses",
			RelayFormat:      "openai_responses",
			RequestBody:      s.req,
			ResponseBody:     resp,
			RequestTime:      now + int64(i),
			ResponseTime:     now + int64(i) + 1,
			ValidationStatus: ConversationValidationValid,
		}))
	}

	filter := model.ConversationLogQuery{StartTime: now, EndTime: now + 100}
	filterJSON, err := common.Marshal(filter)
	require.NoError(t, err)
	outputDir := filepath.Join(t.TempDir(), "export")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	job := &model.ConversationExportJob{
		CreatedAt:        now,
		UpdatedAt:        now,
		JobId:            "job-api-toolfill",
		Mode:             conversation_log_setting.ExportModeAPIHijackJSONL,
		FilterJSON:       string(filterJSON),
		ShardTargetBytes: 1 << 30,
		ShardMaxBytes:    1 << 30,
		Status:           model.ConversationExportJobStatusRunning,
		OutputDirectory:  outputDir,
		Trigger:          "manual",
	}
	require.NoError(t, model.CreateConversationExportJob(job))
	require.NoError(t, executeExportJob(context.Background(), job))

	manifestBytes, err := os.ReadFile(filepath.Join(outputDir, "manifest.json"))
	require.NoError(t, err)
	var manifest TopManifest
	require.NoError(t, common.Unmarshal(manifestBytes, &manifest))
	require.Len(t, manifest.Shards, 1, "both records are responses-kind → one shard")

	data := string(readGzipBytes(t, filepath.Join(outputDir, manifest.Shards[0].File)))
	require.Contains(t, data, "Looks up a target profile",
		"session A's exported record must borrow session B's tool definition via the batched replay fill")
}

// Check the recipient, not a string match against the entire gzip: the donor
// already contains the marker even if the recipient was never enriched.
func TestAPIHijackToolFillRecipientWire(t *testing.T) {
	setupConversationExportJobTestDB(t)
	setCrossSessionToolFill(t, true)
	const now = int64(1710000000)
	const schema = `{"type":"object","properties":{"key":{"type":"string"},"cap":{"type":"integer","maximum":9007199254740993}},"required":["key"]}`
	const native = `{"type":"function","name":"lookup_fixture","description":"real schema","strict":false,"parameters":` + schema + `}`
	const history = `[{"type":"message","role":"user","content":"tick"},{"type":"reasoning","encrypted_content":"opaque","meta":9007199254740993}]`
	const response = `{"output":[{"type":"function_call","name":"lookup_fixture","call_id":"c","arguments":"{\"key\":\"abc\"}"}]}`
	for i, req := range []string{
		`{"model":"gpt-5","input":` + history + `}`,
		`{"model":"gpt-5","input":"donor","tools":[` + native + `]}`,
		`{"model":"gpt-5","input":"old","tools":[{"type":"function","function":{"name":"lookup_fixture","description":"real schema","strict":false,"parameters":` + schema + `}}]}`,
	} {
		resp := response
		if i > 0 {
			resp = `{"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`
		}
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt: now + int64(i), SessionId: fmt.Sprintf("wire-%d", i), Provider: "openai",
			RelayFormat: "openai_responses", RequestPath: "/v1/responses", RequestBody: req, ResponseBody: resp,
			RequestTime: now + int64(i), ResponseTime: now + int64(i) + 1, ValidationStatus: ConversationValidationValid,
		}))
	}
	out := t.TempDir()
	job := &model.ConversationExportJob{
		CreatedAt: now, UpdatedAt: now, JobId: "job-wire-recipient", Mode: conversation_log_setting.ExportModeAPIHijackJSONL,
		FilterJSON: "{}", ShardTargetBytes: 1 << 20, ShardMaxBytes: 1 << 20, Status: model.ConversationExportJobStatusRunning,
		OutputDirectory: out, Trigger: "manual",
	}
	require.NoError(t, model.CreateConversationExportJob(job))
	require.NoError(t, executeExportJob(context.Background(), job))
	data, err := os.ReadFile(filepath.Join(out, "manifest.json"))
	require.NoError(t, err)
	var manifest TopManifest
	require.NoError(t, common.Unmarshal(data, &manifest))
	require.Len(t, manifest.Shards, 1)
	rows := map[string]StrictAPIRecord{}
	body := string(readGzipBytes(t, filepath.Join(out, manifest.Shards[0].File)))
	for line := range strings.SplitSeq(strings.TrimSpace(body), "\n") {
		var rec StrictAPIRecord
		require.NoError(t, common.Unmarshal([]byte(line), &rec))
		rows[rec.SessionID] = rec
	}
	require.Len(t, rows, 3)
	wantStats := &ConversationToolFillStats{CheckedRecords: 3, GapRecords: 1, MissingBefore: 1, CrossSession: 1, Filled: 1, FillRate: 1}
	require.Equal(t, wantStats, manifest.Summary.ToolFill)
	persisted, err := model.GetConversationExportJobByJobID(job.JobId)
	require.NoError(t, err)
	var report ConversationExportQualityReport
	require.NoError(t, common.UnmarshalJsonStr(persisted.QualityReportJSON, &report))
	require.Equal(t, wantStats, report.ToolFill)
	for _, id := range []string{"wire-1", "wire-0", "wire-2"} {
		t.Run(id, func(t *testing.T) {
			rec := rows[id]
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.UnmarshalJsonStr(rec.RequestBody, &req))
			tools := req.GetToolsMap()
			require.Len(t, tools, 1)
			require.Equal(t, "lookup_fixture", tools[0]["name"])
			require.Equal(t, "real schema", tools[0]["description"])
			require.Equal(t, false, tools[0]["strict"])
			require.NotContains(t, tools[0], "function")
			require.Contains(t, rec.RequestBody, `"maximum":9007199254740993`)
			chat, err := ResponsesRequestToChatCompletionsRequest(&req)
			require.NoError(t, err)
			require.Len(t, chat.Tools, 1)
			require.Equal(t, "lookup_fixture", chat.Tools[0].Function.Name)
			if id == "wire-0" {
				require.Contains(t, rec.RequestBody, history)
				require.Equal(t, response, rec.ResponseBody)
			}
		})
	}
}

func TestAPIHijackToolFillMixedAndScoped(t *testing.T) {
	setupConversationExportJobTestDB(t)
	setCrossSessionToolFill(t, true)
	const now = int64(1710000000)
	const req = `{"model":"gpt-5","input":[{"type":"function_call","call_id":"c","name":"pick_fixture","arguments":"{}"},{"type":"function_call","call_id":"c2","name":"pick_fixture","arguments":"{}"},{"type":"function_call","call_id":"c3","name":"missing_fixture","arguments":"{}"}]}`
	const resp = `{"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`
	for i, body := range []string{
		req,
		`{"model":"gpt-5","input":"a","tools":[{"type":"function","name":"pick_fixture","description":"wrong owner","parameters":{"type":"object"}}]}`,
		`{"model":"gpt-5","input":"b","tools":[{"type":"function","name":"pick_fixture","description":"same owner","parameters":{"type":"object"}}]}`,
	} {
		user := 71
		if i == 1 {
			user = 82
		}
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt: now + int64(i), SessionId: "shared-id", UserId: user, Provider: "openai",
			RelayFormat: "openai_responses", RequestPath: "/v1/responses", RequestBody: body, ResponseBody: resp,
			RequestTime: now + int64(i), ResponseTime: now + int64(i) + 1, ValidationStatus: ConversationValidationValid,
		}))
	}
	var out strings.Builder
	ids, summary, err := ExportConversationLogsJSONL(context.Background(), &out, model.ConversationLogQuery{}, conversation_log_setting.ExportModeAPIHijackJSONL)
	require.NoError(t, err)
	require.Len(t, ids, 3)
	require.Equal(t, &ConversationToolFillStats{CheckedRecords: 3, GapRecords: 1, RemainingRecords: 1, MissingBefore: 2, Filled: 1, SameSession: 1, Remaining: 1, FillRate: 0.5}, summary.ToolFill)
	first, _, ok := strings.Cut(out.String(), "\n")
	require.True(t, ok)
	var row StrictAPIRecord
	require.NoError(t, common.UnmarshalJsonStr(first, &row))
	require.Contains(t, row.RequestBody, "same owner")
	require.NotContains(t, row.RequestBody, "wrong owner")
	require.Equal(t, "shared-id", row.SessionID)
	require.Equal(t, resp, row.ResponseBody)
	var raw map[string]any
	require.NoError(t, common.UnmarshalJsonStr(first, &raw))
	require.Len(t, raw, 6, "user information and counters must not leak into customer records")

	setCrossSessionToolFill(t, false)
	out.Reset()
	_, summary, err = ExportConversationLogsJSONL(context.Background(), &out, model.ConversationLogQuery{}, conversation_log_setting.ExportModeAPIHijackJSONL)
	require.NoError(t, err)
	require.Nil(t, summary.ToolFill)
	first, _, ok = strings.Cut(out.String(), "\n")
	require.True(t, ok)
	require.NoError(t, common.UnmarshalJsonStr(first, &row))
	require.Equal(t, req, row.RequestBody)
}

const nsLookup = `{"type":"function","name":"lookup","description":"Find invoice","strict":false,"parameters":{"type":"object","properties":{"key":{"type":"integer","maximum":9007199254740997}},"required":["key"]}}`
const nsGrammar = `{"type":"custom","name":"annotate","description":"Annotation","format":{"type":"grammar","syntax":"lark","definition":"start: WORD"}}`
const nsSibling = `{"type":"function","name":"other","description":"Sibling only","parameters":{"type":"object"}}`
const nsDonor = `{"model":"gpt-5","input":"ordinary","tools":[{"type":"namespace","name":"billing","description":"Invoice actions","tools":[` + nsLookup + `,` + nsGrammar + `,` + nsSibling + `]}]}`
const nsInput = `[{"type":"function_call","namespace":"billing","name":"lookup","call_id":"c","arguments":"{\"key\":9007199254740993}"}]`
const nsTarget = `{"model":"gpt-5","input":` + nsInput + `}`
const nsResponse = `{"output":[{"type":"custom_tool_call","namespace":"billing","name":"annotate","call_id":"c2","input":"note"}]}`

func TestToolFillNamespaceIsolation(t *testing.T) {
	pool := newSessionToolPool()
	const top = `{"tools":[` + nsLookup + `]}`
	pool.addRequestBody("openai", top)
	pool.addRequestBody("openai", strings.ReplaceAll(nsDonor, "billing", "directory"))
	// A top-level function of the same name is neither the target nor a source.
	want := strings.TrimSuffix(nsTarget, "}") + `,"tools":[` + nsLookup + `]}`
	got, stats := enrichAPITools("openai", "target", want, nil, pool)
	require.Equal(t, want, got)
	require.EqualValues(t, 1, stats.Remaining)
	require.Zero(t, stats.Filled)
	pool.addRequestBody("openai", nsDonor)
	got, stats = enrichAPITools("openai", "target", want, nil, pool)
	require.EqualValues(t, 1, stats.CrossSession)
	require.JSONEq(t, nsLookup, gjson.Get(got, "tools.0").Raw)
	require.Equal(t, "billing", gjson.Get(got, "tools.1.name").String())
	require.JSONEq(t, nsLookup, gjson.Get(got, "tools.1.tools.0").Raw)
	require.Len(t, gjson.Get(got, "tools.1.tools").Array(), 1)
	require.NotContains(t, got, "directory")
	require.Contains(t, got, nsInput)
	require.Contains(t, got, "9007199254740997")
	// Both local scopes are complete and neither should change.
	again, check := enrichAPITools("openai", "target", got, nil, pool)
	require.Equal(t, got, again)
	require.Zero(t, check.MissingBefore)
}

func TestToolFillNamespaceExistingGroup(t *testing.T) {
	p := newSessionToolPool()
	p.addRequestBody("openai", nsDonor)
	const req = `{"model":"gpt-5","input":` + nsInput + `,"tools":[{"type":"namespace","name":"billing","description":"Local description","private_extension":true,"tools":[` + nsSibling + `]}]}`
	rec := StrictAPIRecord{SessionID: "another", Provider: "openai", RequestBody: req, ResponseBody: nsResponse}
	got := enrichStrictAPIRecord(&rec, p, 3)
	require.EqualValues(t, 2, got.Filled)
	require.EqualValues(t, 2, got.CrossSession)
	require.Equal(t, nsResponse, rec.ResponseBody)
	require.Len(t, gjson.Get(rec.RequestBody, "tools").Array(), 1)
	group := gjson.Get(rec.RequestBody, "tools.0")
	require.Equal(t, "Local description", group.Get("description").Str)
	require.True(t, group.Get("private_extension").Bool())
	require.Len(t, group.Get("tools").Array(), 3)
	require.JSONEq(t, nsSibling, group.Get("tools.0").Raw)
	require.JSONEq(t, nsGrammar, group.Get(`tools.#(name=="annotate")`).Raw)
	require.JSONEq(t, nsLookup, group.Get(`tools.#(name=="lookup")`).Raw)
	// A group cannot be lent as a bare function or to a different namespace.
	bare := strings.Replace(nsTarget, `,"namespace":"billing"`, "", 1)
	no, remaining := enrichAPITools("openai", "another", bare, nil, p)
	require.Equal(t, bare, no)
	require.EqualValues(t, 1, remaining.Remaining)
	// A deferred root function may identify itself as the namespace.
	deferred := strings.Replace(nsTarget, "billing", "lookup", 1)
	top := strings.TrimSuffix(deferred, "}") + `,"tools":[` + nsLookup + `]}`
	no, remaining = enrichAPITools("openai", "another", top, nil, p)
	require.Equal(t, top, no)
	require.Zero(t, remaining.MissingBefore)
	// One call in each namespace counts separately, even with identical names.
	pair := strings.TrimSuffix(nsInput, "]") + "," + strings.TrimPrefix(strings.Replace(nsInput, "billing", "shipping", 1), "[")
	both := strings.Replace(nsTarget, nsInput, pair, 1)
	handled, s := enrichAPITools("openai", "another", both, nil, p)
	require.EqualValues(t, 2, s.MissingBefore)
	require.EqualValues(t, 1, s.Filled)
	require.EqualValues(t, 1, s.Remaining)
	require.Len(t, gjson.Get(handled, "tools").Array(), 1)
}

func TestToolFillNamespaceConflicts(t *testing.T) {
	// Neither parent is present locally. Joining incompatible donor groups
	// by name would assign an arbitrary description to one of the members.
	const a = `{"tools":[{"type":"namespace","name":"billing","description":"Invoices","tools":[` + nsLookup + `]}]}`
	const b = `{"tools":[{"type":"namespace","name":"billing","description":"Unrelated","tools":[` + nsGrammar + `]}]}`
	for _, order := range [][]string{{a, b}, {b, a}} {
		p := newSessionToolPool()
		for _, raw := range order {
			p.addRequestBody("openai", raw)
		}
		got, stats := enrichAPITools("openai", "target", nsTarget, common.RawMessage(nsResponse), p)
		require.Equal(t, nsTarget, got)
		require.EqualValues(t, 2, stats.Ambiguous)
		require.EqualValues(t, 2, stats.Remaining)
		require.Equal(t, nsTarget, completeConversationRequestBody("openai", nsTarget, nsResponse, order...))
	}
	// The recipient's own namespace description wins. Identical candidate
	// functions then describe just one possible patch, not a conflict.
	p := newSessionToolPool()
	p.addRequestBody("openai", a)
	p.addRequestBody("openai", strings.Replace(a, "Invoices", "Another description", 1))
	const local = `{"input":` + nsInput + `,"tools":[{"type":"namespace","name":"billing","description":"Local","tools":[]}]}`
	got, stats := enrichAPITools("openai", "target", local, nil, p)
	require.EqualValues(t, 1, stats.CrossSession)
	require.Equal(t, "Local", gjson.Get(got, "tools.0.description").Str)
	require.JSONEq(t, nsLookup, gjson.Get(got, "tools.0.tools.0").Raw)
	p.addRequestBody("openai", strings.Replace(a, "Find invoice", "Other operation", 1))
	got, stats = enrichAPITools("openai", "target", local, nil, p)
	require.Equal(t, local, got)
	require.EqualValues(t, 1, stats.Ambiguous)
}

func TestToolFillNamespaceFunctionOptions(t *testing.T) {
	const opts = `"output_schema":{"type":"integer","maximum":9007199254740997},"allowed_callers":["direct"],"async":false,"defer_loading":true`
	decl := strings.TrimSuffix(nsLookup, "}") + "," + opts + "}"
	donor := strings.Replace(nsDonor, nsLookup, decl, 1)
	p := newSessionToolPool()
	p.addRequestBody("openai", donor)
	got, stats := enrichAPITools("openai", "target", nsTarget, nil, p)
	require.EqualValues(t, 1, stats.Filled)
	require.JSONEq(t, decl, gjson.Get(got, "tools.0.tools.0").Raw)
	require.Equal(t, "9007199254740997", gjson.Get(got, "tools.0.tools.0.output_schema.maximum").Raw)
	p.addRequestBody("openai", strings.Replace(donor, `"defer_loading":true`, `"defer_loading":false`, 1))
	got, stats = enrichAPITools("openai", "target", nsTarget, nil, p)
	require.Equal(t, nsTarget, got)
	require.EqualValues(t, 1, stats.Ambiguous)
}

func TestAPIHijackToolFillNamespaceGzip(t *testing.T) {
	setupConversationExportJobTestDB(t)
	setCrossSessionToolFill(t, true)
	const now = int64(1710000000)
	const done = `{"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`
	for _, entry := range []struct {
		id        string
		owner     int
		req, resp string
	}{
		{"same-id", 77, nsTarget, nsResponse},
		{"same-id", 78, strings.Replace(nsDonor, "Find invoice", "Wrong context", 1), done},
		{"same-id", 77, nsDonor, done},
	} {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt: now, UserId: entry.owner, SessionId: entry.id, Provider: "openai", RelayFormat: "openai_responses",
			RequestPath: "/v1/responses", RequestBody: entry.req, ResponseBody: entry.resp, RequestTime: now, ResponseTime: now + 1,
			ValidationStatus: ConversationValidationValid,
		}))
	}
	out := t.TempDir()
	job := &model.ConversationExportJob{CreatedAt: now, UpdatedAt: now, JobId: "job-groups", Mode: conversation_log_setting.ExportModeAPIHijackJSONL, FilterJSON: "{}", ShardTargetBytes: 1 << 20, ShardMaxBytes: 1 << 20, Status: model.ConversationExportJobStatusRunning, OutputDirectory: out, Trigger: "manual"}
	require.NoError(t, model.CreateConversationExportJob(job))
	require.NoError(t, executeExportJob(context.Background(), job))
	data, err := os.ReadFile(filepath.Join(out, "manifest.json"))
	require.NoError(t, err)
	var m TopManifest
	require.NoError(t, common.Unmarshal(data, &m))
	require.Len(t, m.Shards, 1)
	lines := strings.Split(strings.TrimSpace(string(readGzipBytes(t, filepath.Join(out, m.Shards[0].File)))), "\n")
	require.Len(t, lines, 3)
	var row StrictAPIRecord
	require.NoError(t, common.UnmarshalJsonStr(lines[0], &row))
	require.Contains(t, row.RequestBody, nsInput)
	require.Equal(t, nsResponse, row.ResponseBody)
	var parsed dto.OpenAIResponsesRequest
	require.NoError(t, common.UnmarshalJsonStr(row.RequestBody, &parsed))
	defs := parsed.GetToolsMap()
	require.Len(t, defs, 1)
	require.Equal(t, "namespace", defs[0]["type"])
	require.Equal(t, "billing", defs[0]["name"])
	require.Equal(t, "Invoice actions", defs[0]["description"])
	require.Len(t, defs[0]["tools"], 2, "do not copy uncalled siblings")
	require.JSONEq(t, nsLookup, gjson.Get(row.RequestBody, `tools.0.tools.#(name=="lookup")`).Raw)
	require.JSONEq(t, nsGrammar, gjson.Get(row.RequestBody, `tools.0.tools.#(name=="annotate")`).Raw)
	require.Equal(t, &ConversationToolFillStats{CheckedRecords: 3, GapRecords: 1, MissingBefore: 2, Filled: 2, SameSession: 2, FillRate: 1}, m.Summary.ToolFill)
}

func TestToolFillPriorityAndConflicts(t *testing.T) {
	const use = `{"model":"gpt-5","input":[{"type":"function_call","call_id":"c","name":"pick_fixture","arguments":"{\"n\":12}"}]}`
	const a = `{"tools":[{"type":"function","name":"pick_fixture","description":"near","parameters":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}}]}`
	const b = `{"tools":[{"type":"function","name":"pick_fixture","description":"other","parameters":{"type":"object","properties":{"n":{"type":"number"}},"required":["n"]}}]}`
	const wrong = `{"tools":[{"name":"pick_fixture","description":"wrong","input_schema":{"type":"object","properties":{"n":{"type":"string"}}}}]}`
	const alias = `{"tools":[{"name":"pick-fixture","description":"alias","input_schema":{"type":"object"}}]}`
	const missing = `{"tools":[]}`
	for _, tc := range []struct {
		label, first, second, source, match string
		want                                ConversationToolFillStats
	}{
		{"same session first", a, b, "here", "near", ConversationToolFillStats{SameSession: 1, Filled: 1}},
		{"arguments select compatible", a, wrong, "elsewhere", "near", ConversationToolFillStats{CrossSession: 1, Filled: 1}},
		{"incompatible local cannot override", wrong, b, "here", "other", ConversationToolFillStats{CrossSession: 1, Filled: 1}},
		{"ambiguous definitions", a, b, "elsewhere", "", ConversationToolFillStats{Ambiguous: 1, Remaining: 1, RemainingRecords: 1}},
		{"no matching schema", wrong, missing, "other", "", ConversationToolFillStats{Incompatible: 1, Remaining: 1, RemainingRecords: 1}},
		{"no possible source", missing, alias, "here", "", ConversationToolFillStats{Remaining: 1, RemainingRecords: 1}},
	} {
		t.Run(tc.label, func(t *testing.T) {
			for _, reverse := range []bool{false, true} {
				p := newSessionToolPool()
				if reverse {
					p.addTools("second", declaredAPITools(tc.second))
				}
				p.addTools(tc.source, declaredAPITools(tc.first))
				if !reverse {
					p.addTools("second", declaredAPITools(tc.second))
				}
				got, stats := enrichAPITools("openai", "here", use, nil, p)
				want := tc.want
				want.GapRecords, want.CheckedRecords, want.MissingBefore = 1, 1, 1
				require.Equal(t, want, stats)
				if tc.match == "" {
					require.Equal(t, use, got)
					continue
				}
				require.Contains(t, got, `"description":"`+tc.match+`"`)
				again, check := enrichAPITools("openai", "here", got, nil, p)
				require.Equal(t, got, again)
				require.Zero(t, check.MissingBefore)
			}
		})
	}
}

func TestToolFillProtocolRecovery(t *testing.T) {
	const def = `{"tools":[{"type":"function","function":{"name":"find_fixture","description":"verified","parameters":{"type":"object","properties":{"x":{"type":"string"}},"required":["x"]}}}]}`
	const custom = `{"tools":[{"type":"custom","name":"find_fixture","description":"free text","format":{"type":"grammar","syntax":"lark","definition":"start: WORD"}}]}`
	pool := newSessionToolPool()
	pool.addRequestBody("openai", def)
	pool.addRequestBody("openai", custom)
	for _, tc := range []struct{ label, provider, req, resp, tools string }{
		{"Chat preserves local description", "openai", `{"messages":[],"tools":[{"type":"function","function":{"name":"find_fixture","description":"local","strict":false}}]}`, `{"choices":[{"message":{"tool_calls":[{"function":{"name":"find_fixture","arguments":"{\"x\":\"a\"}"}}]}}]}`, `[{"type":"function","function":{"name":"find_fixture","description":"local","strict":false,"parameters":{"type":"object","properties":{"x":{"type":"string"}},"required":["x"]}}}]`},
		{"Claude input schema", "anthropic", `{"messages":[],"tools":[{"name":"find_fixture","input_schema":{},"cache_control":{"type":"ephemeral"}}]}`, `{"content":[{"type":"tool_use","id":"z","name":"find_fixture","input":{"x":"b"}}]}`, `[{"name":"find_fixture","description":"verified","cache_control":{"type":"ephemeral"},"input_schema":{"type":"object","properties":{"x":{"type":"string"}},"required":["x"]}}]`},
		{"Gemini native", "google", `{"contents":[{"role":"model","parts":[{"functionCall":{"name":"find_fixture","args":{"x":"a"}}}]}]}`, `{}`, `[{"functionDeclarations":[{"name":"find_fixture","description":"verified","parameters":{"type":"object","properties":{"x":{"type":"string"}},"required":["x"]}}]}]`},
		{"Responses free-form tool", "openai", `{"input":"hi"}`, `{"output":[{"type":"custom_tool_call","name":"find_fixture","input":"hello"}]}`, `[{"type":"custom","name":"find_fixture","description":"free text","format":{"type":"grammar","syntax":"lark","definition":"start: WORD"}}]`},
	} {
		t.Run(tc.label, func(t *testing.T) {
			rec := StrictAPIRecord{SessionID: "z", Provider: tc.provider, RequestBody: tc.req, ResponseBody: tc.resp}
			stats := enrichStrictAPIRecord(&rec, pool, 0)
			require.EqualValues(t, 1, stats.CrossSession)
			require.Equal(t, tc.resp, rec.ResponseBody)
			var body struct {
				Tools common.RawMessage `json:"tools"`
			}
			require.NoError(t, common.UnmarshalJsonStr(rec.RequestBody, &body))
			require.JSONEq(t, tc.tools, string(body.Tools))
		})
	}
}

func TestToolFillNoGuessingOrDropping(t *testing.T) {
	const call = `{"input":[{"type":"function_call","name":"mcp__test__fixture","arguments":"{}"}]}`
	require.Equal(t, call, completeConversationRequestBody("openai", call, "{}"))
	const template = `{"input":[{"type":"function_call","name":"mcp__test__fixture","arguments":"{}"}],"tools":[{"type":"function","name":"mcp__test__fixture","description":"Runtime-provided MCP tool.","parameters":{"type":"object","properties":{},"additionalProperties":true}}]}`
	p := newSessionToolPool()
	p.addRequestBody("openai", template)
	original, stats := enrichAPITools("openai", "target", call, nil, p)
	require.Equal(t, call, original)
	require.EqualValues(t, 1, stats.Remaining)
	p.addRequestBody("openai", `{"tools":[{"name":"mcp__test__fixture","description":"real","input_schema":{"type":"object"}}]}`)
	got, stats := enrichAPITools("openai", "target", template, nil, p)
	require.EqualValues(t, 1, stats.Filled)
	require.Contains(t, got, `"description":"real"`)
	const unsafe = `{"input":"hi","tools":[{"name":"a","name":"b"}]}`
	got, stats = enrichAPITools("openai", "target", unsafe, nil, p)
	require.Equal(t, unsafe, got)
	require.EqualValues(t, 1, stats.UncheckedRecords)
	clean, stats := enrichAPITools("openai", "target", call, nil, newSessionToolPool())
	require.Equal(t, call, clean, "an independent batch cannot borrow from a previous one")
	require.EqualValues(t, 1, stats.Remaining)
}

// Production capture includes the two raw exchange slots. If neither source
// declares even a familiar name, the API copy must not invent a definition.
func TestToolFillOnlyUsesExchangeEvidence(t *testing.T) {
	const bare = `{"model":"gpt-5","input":[{"type":"function_call","name":"Read","arguments":"{\"file_path\":\"abc\"}"}]}`
	for _, source := range []string{"", bare} {
		got := completeConversationRequestBody("openai", bare, "{}", source, source)
		require.Equal(t, bare, got)
	}
	const conflict = `{"input":"hi","tools":[{"type":"function","name":"read_one","description":"wrong","parameters":{"type":"object"},"function":{"name":"read_another","description":"conflict","parameters":{"type":"object"}}}]}`
	require.Empty(t, declaredAPITools(conflict), "conflicting declarations must not enter the pool")
	require.Equal(t, conflict, completeConversationRequestBody("openai", conflict, "{}", "", ""))
}

func TestToolFillMatchesExactNumericArguments(t *testing.T) {
	const trueDef = `{"tools":[{"name":"ledger","description":"exact","input_schema":{"type":"object","properties":{"key":{"const":9007199254740993}},"required":["key"]}}]}`
	wrong := strings.NewReplacer("exact", "rounded", "9007199254740993", "9007199254740992").Replace(trueDef)
	p := newSessionToolPool()
	p.addRequestBody("anthropic", trueDef)
	p.addRequestBody("anthropic", wrong)
	const toolUse = `{"type":"tool_use","id":"c","name":"ledger","input":{"key":9007199254740993}}`
	for _, fromResponse := range []bool{false, true} {
		row := StrictAPIRecord{Provider: "anthropic", RequestBody: `{"messages":[]}`, ResponseBody: "{}"}
		if fromResponse {
			row.ResponseBody = `{"content":[` + toolUse + `]}`
		} else {
			row.RequestBody = `{"messages":[{"role":"assistant","content":[` + toolUse + `]}]}`
		}
		before := row.ResponseBody
		stats := enrichStrictAPIRecord(&row, p, 1)
		require.EqualValues(t, 1, stats.Filled)
		require.Contains(t, row.RequestBody, `"description":"exact"`)
		require.NotContains(t, row.RequestBody, "rounded")
		require.Equal(t, before, row.ResponseBody)
	}
}

func TestShardWriterStateWaitsForQueuedShardCompression(t *testing.T) {
	dir := t.TempDir()
	outputDir := filepath.Join(dir, "out")
	tmpDir := filepath.Join(dir, "tmp")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	require.NoError(t, os.MkdirAll(tmpDir, 0o755))

	state := &shardWriterState{
		mode:             "api_hijack_jsonl",
		outputDir:        outputDir,
		tmpDir:           tmpDir,
		createdAt:        1710000000,
		shardTargetBytes: 1 << 20,
		shardMaxBytes:    1 << 20,
	}
	require.NoError(t, state.appendLine(context.Background(), []byte(`{"id":1}`), []int{1}, 0, 100, 110, conversationDataKindResponses))
	require.NoError(t, state.closeCurrentShard(context.Background()))
	require.NoError(t, state.appendLine(context.Background(), []byte(`{"id":2}`), []int{2}, 0, 120, 130, conversationDataKindMessages))
	require.NoError(t, state.closeCurrentShard(context.Background()))

	require.EqualValues(t, 2, state.totalRecordCount)
	require.Len(t, state.shards, 0)
	require.NoError(t, state.waitForShardCompression(context.Background()))

	require.Len(t, state.shards, 2)
	require.Equal(t, 1, state.shards[0].Index)
	require.Equal(t, 2, state.shards[1].Index)
	require.Len(t, state.shardIDPaths, 2)
	require.FileExists(t, filepath.Join(outputDir, state.shards[0].File))
	require.FileExists(t, filepath.Join(outputDir, state.shards[1].File))
	require.Greater(t, state.totalCompressed, int64(0))
}

func TestShardWriterStateUploadsShardAsCompressionCompletes(t *testing.T) {
	setupConversationExportJobTestDB(t)

	var putCount int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NotEmpty(t, r.Header.Get("Authorization"))
		if r.Method != http.MethodPut {
			t.Fatalf("unexpected S3 request: %s %s", r.Method, r.URL.String())
		}
		atomic.AddInt32(&putCount, 1)
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	dir := t.TempDir()
	outputDir := filepath.Join(dir, "out")
	tmpDir := filepath.Join(dir, "tmp")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	require.NoError(t, os.MkdirAll(tmpDir, 0o755))

	job := &model.ConversationExportJob{
		JobId:           "s3-streaming-test",
		Mode:            conversation_log_setting.ExportModeAPIHijackJSONL,
		Trigger:         "auto",
		OutputDirectory: outputDir,
		S3Upload:        true,
	}
	uploader, err := newConversationExportS3ShardUploadPipeline(context.Background(), job, conversation_log_setting.S3Setting{
		Enabled:           true,
		Endpoint:          server.URL,
		Region:            "ap-southeast-1",
		Bucket:            "temporary-3",
		AccessKey:         "ak",
		SecretKey:         "sk",
		Prefix:            "exports/conversation",
		UploadConcurrency: 1,
	}, time.Now(), nil)
	require.NoError(t, err)

	state := &shardWriterState{
		jobID:            job.JobId,
		mode:             job.Mode,
		trigger:          job.Trigger,
		outputDir:        outputDir,
		tmpDir:           tmpDir,
		createdAt:        1710000000,
		shardTargetBytes: 1 << 20,
		shardMaxBytes:    1 << 20,
		s3Uploader:       uploader,
	}
	defer state.abortShardCompression()

	require.NoError(t, state.appendLine(context.Background(), []byte(`{"id":1}`), []int{1}, 0, 100, 110, conversationDataKindResponses))
	require.NoError(t, state.closeCurrentShard(context.Background()))

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&putCount) > 0
	}, time.Second, 10*time.Millisecond)
	require.NoError(t, state.waitForShardCompression(context.Background()))
	require.NoError(t, state.waitForS3Uploads(context.Background()))
	require.Len(t, state.shards, 1)
	require.Greater(t, state.totalCompressed, int64(0))
}

func TestShardCompressorPoolReturnsCompressionError(t *testing.T) {
	dir := t.TempDir()
	pool := newShardCompressorPool(context.Background(), 1, 1, nil)
	require.NoError(t, pool.Submit(shardCompressionJob{
		Index:      1,
		TmpPath:    filepath.Join(dir, "missing.jsonl.gz"),
		OutputPath: filepath.Join(dir, "out.jsonl.gz"),
		DataPayloads: []shardDataFilePayload{{
			ShardDataFile: ShardDataFile{
				Path:              "data.jsonl",
				UncompressedBytes: 10,
			},
			SourcePath: filepath.Join(dir, "missing.jsonl"),
		}},
	}))

	results, err := pool.Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "compress shard 1")
	require.Empty(t, results)
}

func TestExportJobDeliveryModeCoercesSessionToAPIHijack(t *testing.T) {
	settings := conversation_log_setting.ConversationLogSetting{
		DefaultExportMode: conversation_log_setting.ExportModeSessionJSONL,
	}

	require.Equal(
		t,
		conversation_log_setting.ExportModeAPIHijackJSONL,
		exportJobDeliveryMode("", settings),
	)
	require.Equal(
		t,
		conversation_log_setting.ExportModeAPIHijackJSONL,
		exportJobDeliveryMode(conversation_log_setting.ExportModeSessionJSONL, settings),
	)
	require.Equal(
		t,
		conversation_log_setting.ExportModeAPIHijackJSONL,
		exportJobDeliveryMode(conversation_log_setting.ExportModeAPIHijackJSONL, settings),
	)
}

func TestExportJobLocalExportEnabledHonorsGlobalDisable(t *testing.T) {
	trueValue := true
	falseValue := false

	require.True(t, exportJobLocalExportEnabled(ExportJobCreateRequest{}, conversation_log_setting.ConversationLogSetting{
		LocalExportEnabled: true,
	}))
	require.False(t, exportJobLocalExportEnabled(ExportJobCreateRequest{
		LocalExportEnabled: &falseValue,
	}, conversation_log_setting.ConversationLogSetting{
		LocalExportEnabled: true,
	}))
	require.False(t, exportJobLocalExportEnabled(ExportJobCreateRequest{
		LocalExportEnabled: &trueValue,
	}, conversation_log_setting.ConversationLogSetting{
		LocalExportEnabled: false,
	}))
}

func TestCleanupLocalExportArtifactsClearsPaths(t *testing.T) {
	setupConversationExportJobTestDB(t)

	outputDir := filepath.Join(t.TempDir(), "export")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	manifestPath := filepath.Join(outputDir, "manifest.json")
	require.NoError(t, os.WriteFile(manifestPath, []byte(`{}`), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(outputDir, "shard-0001.jsonl.gz"), []byte("data"), 0o644))

	job := &model.ConversationExportJob{
		JobId:           "job-local-cleanup",
		OutputDirectory: outputDir,
		ManifestPath:    manifestPath,
	}
	require.NoError(t, model.CreateConversationExportJob(job))

	require.NoError(t, cleanupLocalExportArtifacts(job))
	_, err := os.Stat(outputDir)
	require.True(t, os.IsNotExist(err))

	fresh, err := model.GetConversationExportJobByJobID(job.JobId)
	require.NoError(t, err)
	require.Empty(t, fresh.OutputDirectory)
	require.Empty(t, fresh.ManifestPath)
}

func TestConversationDataKindForRecordsPreservesSessionIntegrity(t *testing.T) {
	require.Equal(t, conversationDataKindResponses, conversationDataKindForRecords([]*model.ConversationLog{
		{RequestPath: "/v1/responses"},
		{RequestPath: "/v1/responses?stream=true"},
	}))
	require.Equal(t, conversationDataKindMixed, conversationDataKindForRecords([]*model.ConversationLog{
		{RequestPath: "/v1/responses"},
		{RequestPath: "/v1/messages"},
	}))
	require.Equal(t, conversationDataKindMixed, conversationDataKindForRecords([]*model.ConversationLog{
		{RequestPath: "/v1/unknown"},
	}))
}

// TestConversationDataKindExportable pins the export-scope policy: only the
// Responses, Messages and Gemini conversations are exportable; other completions and
// unclassifiable ("mixed") traffic is dropped before reaching a shard.
func TestConversationDataKindExportable(t *testing.T) {
	require.True(t, conversationDataKindExportable(conversationDataKindResponses))
	require.True(t, conversationDataKindExportable(conversationDataKindMessages))
	require.True(t, conversationDataKindExportable(conversationDataKindGemini))
	require.True(t, conversationDataKindExportable(conversationDataKindGeminiChat))
	require.False(t, conversationDataKindExportable(conversationDataKindCompletions))
	require.False(t, conversationDataKindExportable(conversationDataKindMixed))
	require.False(t, conversationDataKindExportable("unknown"))
	require.False(t, conversationDataKindExportable(""))
}

func TestSessionProcessedSourceIDsAllowDeletingRejectedSessionRows(t *testing.T) {
	setupConversationExportJobTestDB(t)
	requestBody := `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`
	responseBody := `{"choices":[{"message":{"role":"assistant","content":"hello"}}],"usage":{"total_tokens":2}}`
	now := int64(1710000000)
	for i := 1; i <= 2; i++ {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt:        now + int64(i),
			SessionId:        "sess_rejected",
			Provider:         "openai",
			RequestPath:      "/v1/chat/completions",
			RequestBody:      requestBody,
			ResponseBody:     responseBody,
			RequestTime:      now + int64(i),
			ResponseTime:     now + int64(i) + 1,
			ValidationStatus: ConversationValidationValid,
		}))
	}

	state := &shardWriterState{
		jobID:  "job-session-cleanup",
		tmpDir: t.TempDir(),
	}
	_, eligible, _, err := writeSessionBuckets(context.Background(), model.ConversationLogQuery{}, state)
	require.NoError(t, err)
	require.EqualValues(t, 2, eligible)
	require.EqualValues(t, 2, state.processedIDCount)

	require.NoError(t, state.markProcessedSourceRecordsExported(context.Background()))
	deleted, err := model.DeleteConversationLogsByExportBatchID(context.Background(), "job-session-cleanup", 200)
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted)

	var remaining int64
	require.NoError(t, model.LOG_DB.Model(&model.ConversationLog{}).Count(&remaining).Error)
	require.EqualValues(t, 0, remaining)
}

func TestDeleteConversationLogsByExportBatchIDReportsProgress(t *testing.T) {
	setupConversationExportJobTestDB(t)
	now := int64(1710000000)
	ids := make([]int, 0, 5)
	for i := 1; i <= 5; i++ {
		log := &model.ConversationLog{
			CreatedAt:        now + int64(i),
			SessionId:        "sess_delete_progress",
			Provider:         "openai",
			RequestPath:      "/v1/chat/completions",
			RequestBody:      `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`,
			ResponseBody:     `{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`,
			RequestTime:      now + int64(i),
			ResponseTime:     now + int64(i) + 1,
			ValidationStatus: ConversationValidationValid,
		}
		require.NoError(t, model.CreateConversationLog(log))
		ids = append(ids, log.Id)
	}
	require.NoError(t, model.MarkConversationLogsExported(ids, "job-delete-progress", now))

	var updates []int64
	deleted, err := model.DeleteConversationLogsByExportBatchIDWithProgress(context.Background(), "job-delete-progress", 2, func(deleted int64) {
		updates = append(updates, deleted)
	})

	require.NoError(t, err)
	require.EqualValues(t, 5, deleted)
	require.Equal(t, []int64{2, 4, 5}, updates)
}

func TestAutoExportDeleteAfterPreservesUnexportedInvalidRows(t *testing.T) {
	setupConversationExportJobTestDB(t)
	requestBody := `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`
	responseBody := `{"choices":[{"message":{"role":"assistant","content":"hello"}}],"usage":{"total_tokens":2}}`
	now := int64(1710000000)

	inScopeValid := &model.ConversationLog{
		CreatedAt:        now + 1,
		SessionId:        "sess_auto_valid",
		Provider:         "openai",
		RequestPath:      "/v1/chat/completions",
		RequestBody:      requestBody,
		ResponseBody:     responseBody,
		RequestTime:      now + 1,
		ResponseTime:     now + 2,
		ValidationStatus: ConversationValidationValid,
	}
	inScopeInvalid := &model.ConversationLog{
		CreatedAt:        now + 2,
		SessionId:        "sess_auto_invalid",
		Provider:         "openai",
		RequestPath:      "/v1/chat/completions",
		RequestBody:      requestBody,
		ResponseBody:     "",
		RequestTime:      now + 2,
		ResponseTime:     now + 3,
		ValidationStatus: ConversationValidationInvalid,
		InvalidReason:    "response_body_empty",
	}
	outOfScopeInvalid := &model.ConversationLog{
		CreatedAt:        now - 100,
		SessionId:        "sess_outside",
		Provider:         "openai",
		RequestPath:      "/v1/chat/completions",
		RequestBody:      requestBody,
		ResponseBody:     "",
		RequestTime:      now - 100,
		ResponseTime:     now - 99,
		ValidationStatus: ConversationValidationInvalid,
		InvalidReason:    "response_body_empty",
	}
	require.NoError(t, model.CreateConversationLog(inScopeValid))
	require.NoError(t, model.CreateConversationLog(inScopeInvalid))
	require.NoError(t, model.CreateConversationLog(outOfScopeInvalid))

	filter := model.ConversationLogQuery{StartTime: now, EndTime: now + 10}
	filterJSON, err := common.Marshal(filter)
	require.NoError(t, err)
	outputDir := filepath.Join(t.TempDir(), "export")
	require.NoError(t, os.MkdirAll(outputDir, 0o755))
	job := &model.ConversationExportJob{
		CreatedAt:         now,
		UpdatedAt:         now,
		JobId:             "job-auto-invalid-cleanup",
		Mode:              conversation_log_setting.ExportModeSessionJSONL,
		FilterJSON:        string(filterJSON),
		ShardTargetBytes:  1 << 30,
		ShardMaxBytes:     1 << 30,
		DeleteAfterExport: true,
		Status:            model.ConversationExportJobStatusRunning,
		OutputDirectory:   outputDir,
		Trigger:           "auto",
	}
	require.NoError(t, model.CreateConversationExportJob(job))

	require.NoError(t, executeExportJob(context.Background(), job))

	fresh, err := model.GetConversationExportJobByJobID(job.JobId)
	require.NoError(t, err)
	require.Equal(t, inScopeInvalid.Id, fresh.SnapshotMaxID)
	require.Equal(t, inScopeValid.Id, fresh.ScanPositionID)
	require.EqualValues(t, 1, fresh.ScannedRecords)
	require.EqualValues(t, 1, fresh.TotalRecords)

	var remaining []*model.ConversationLog
	require.NoError(t, model.LOG_DB.Order("id asc").Find(&remaining).Error)
	require.Len(t, remaining, 2)
	require.Equal(t, inScopeInvalid.SessionId, remaining[0].SessionId)
	require.Zero(t, remaining[0].ExportedAt)
	require.Equal(t, outOfScopeInvalid.SessionId, remaining[1].SessionId)
}

func TestSnapshotConversationExportQueryFreezesMaxID(t *testing.T) {
	setupConversationExportJobTestDB(t)
	now := int64(1710000000)

	first := &model.ConversationLog{
		CreatedAt:        now,
		ValidationStatus: ConversationValidationValid,
	}
	require.NoError(t, model.CreateConversationLog(first))

	frozen, err := snapshotConversationExportQuery(context.Background(), model.ConversationLogQuery{})
	require.NoError(t, err)
	require.NotNil(t, frozen.MaxID)
	require.Equal(t, first.Id, *frozen.MaxID)

	second := &model.ConversationLog{
		CreatedAt:        now + 1,
		ValidationStatus: ConversationValidationValid,
	}
	require.NoError(t, model.CreateConversationLog(second))

	records, _, err := model.CountEligibleConversationLogs(context.Background(), frozen, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, records)

	var seenIDs []int
	require.NoError(t, model.ForEachConversationLog(context.Background(), frozen, 1, func(logs []*model.ConversationLog) error {
		for _, log := range logs {
			seenIDs = append(seenIDs, log.Id)
		}
		return nil
	}))
	require.Equal(t, []int{first.Id}, seenIDs)
}

func TestSnapshotConversationExportQueryFreezesEmptyScope(t *testing.T) {
	setupConversationExportJobTestDB(t)

	frozen, err := snapshotConversationExportQuery(context.Background(), model.ConversationLogQuery{})
	require.NoError(t, err)
	require.NotNil(t, frozen.MaxID)
	require.Equal(t, 0, *frozen.MaxID)

	require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
		CreatedAt:        1710000000,
		ValidationStatus: ConversationValidationValid,
	}))

	records, _, err := model.CountEligibleConversationLogs(context.Background(), frozen, false)
	require.NoError(t, err)
	require.EqualValues(t, 0, records)
}

func TestForEachConversationExportLogSelectsOnlyExportColumns(t *testing.T) {
	setupConversationExportJobTestDB(t)
	now := int64(1710000000)
	source := &model.ConversationLog{
		CreatedAt:               now,
		SessionId:               "sess_select",
		SessionIdConfidence:     "low",
		Provider:                "openai",
		ModelName:               "gpt-5",
		RelayFormat:             "openai_responses",
		FinalRequestFormat:      "openai_responses",
		RequestPath:             "/v1/responses",
		RequestBody:             `{"model":"gpt-5","input":"hi"}`,
		ResponseBody:            `{"output":[{"type":"message","content":[{"type":"output_text","text":"hello"}]}]}`,
		ClientRequestBody:       `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`,
		ClientResponseBody:      strings.Repeat("client-response", 128),
		UpstreamRequestBody:     `{"model":"gpt-5","input":"hi","tools":[]}`,
		UpstreamResponseBodyRaw: strings.Repeat("upstream-response", 128),
		StreamChunksPath:        "/tmp/chunks.jsonl",
		UsageJSON:               `{"total_tokens":2}`,
		RequestTime:             now + 1,
		ResponseTime:            now + 2,
		ValidationStatus:        ConversationValidationValid,
		InvalidReason:           "debug_reason",
		StorageBytes:            4096,
	}
	require.NoError(t, model.CreateConversationLog(source))

	var scanned []*model.ConversationLog
	require.NoError(t, forEachConversationExportLog(context.Background(), model.ConversationLogQuery{}, func(logs []*model.ConversationLog) error {
		scanned = append(scanned, logs...)
		return nil
	}))

	require.Len(t, scanned, 1)
	got := scanned[0]
	require.Equal(t, source.Id, got.Id)
	require.Equal(t, "sess_select", got.SessionId)
	require.Equal(t, "low", got.SessionIdConfidence)
	require.Equal(t, "openai", got.Provider)
	require.Equal(t, "gpt-5", got.ModelName)
	require.Equal(t, "openai_responses", got.RelayFormat)
	require.Equal(t, "openai_responses", got.FinalRequestFormat)
	require.Equal(t, "/v1/responses", got.RequestPath)
	require.Equal(t, source.RequestBody, got.RequestBody)
	require.Equal(t, source.ResponseBody, got.ResponseBody)
	require.Equal(t, source.ClientRequestBody, got.ClientRequestBody)
	require.Equal(t, source.UpstreamRequestBody, got.UpstreamRequestBody)
	require.Equal(t, source.RequestTime, got.RequestTime)
	require.Equal(t, source.ResponseTime, got.ResponseTime)
	require.Equal(t, ConversationValidationValid, got.ValidationStatus)
	require.Equal(t, "debug_reason", got.InvalidReason)

	require.Zero(t, got.CreatedAt)
	require.Empty(t, got.ClientResponseBody)
	require.Empty(t, got.UpstreamResponseBodyRaw)
	require.Empty(t, got.StreamChunksPath)
	require.Empty(t, got.UsageJSON)
	require.Zero(t, got.StorageBytes)
}

func TestForEachConversationExportLogSplitsByStorageBudget(t *testing.T) {
	setupConversationExportJobTestDB(t)
	previous := conversation_log_setting.GetSetting()
	t.Cleanup(func() {
		updateConversationLogTestSettings(t, map[string]string{
			"export_scan_batch_size":      strconv.Itoa(previous.ExportScanBatchSize),
			"export_scan_batch_max_bytes": strconv.FormatInt(previous.ExportScanBatchMaxBytes, 10),
		})
	})
	updateConversationLogTestSettings(t, map[string]string{
		"export_scan_batch_size":      "10",
		"export_scan_batch_max_bytes": strconv.FormatInt(1<<20, 10),
	})

	for i := 0; i < 3; i++ {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt:        int64(1710000000 + i),
			SessionId:        "sess_budget",
			Provider:         "openai",
			RequestBody:      `{"model":"gpt-5","messages":[{"role":"user","content":"hi"}]}`,
			ResponseBody:     `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"total_tokens":1}}`,
			RequestTime:      int64(1710000000000 + i),
			ResponseTime:     int64(1710000000100 + i),
			ValidationStatus: ConversationValidationValid,
			StorageBytes:     700 << 10,
		}))
	}

	var batchSizes []int
	require.NoError(t, forEachConversationExportLog(context.Background(), model.ConversationLogQuery{}, func(logs []*model.ConversationLog) error {
		batchSizes = append(batchSizes, len(logs))
		return nil
	}))

	require.Equal(t, []int{1, 1, 1}, batchSizes)
}

func TestConversationLogAsyncWriterRejectsQueueOverMemoryBudget(t *testing.T) {
	writer := &conversationLogAsyncWriter{
		queue: make(chan queuedConversationLog, 2),
	}
	writer.maxQueueBytes.Store(1024)
	writer.maxBatchBytes.Store(1024)

	require.True(t, writer.submit(&model.ConversationLog{StorageBytes: 900}))
	require.False(t, writer.submit(&model.ConversationLog{StorageBytes: 200}))

	item := <-writer.queue
	writer.releaseBytes(item.bytes)
	require.True(t, writer.submit(&model.ConversationLog{StorageBytes: 200}))
}

func TestBuildConversationExportBatchRecommendationSQLiteLimitsMarkDelete(t *testing.T) {
	restoreDBFlags := setConversationExportRecommendationDBTypes(common.DatabaseTypeSQLite)
	defer restoreDBFlags()
	t.Setenv("LOG_SQL_DSN", "")

	recommendation := BuildConversationExportBatchRecommendation(model.ConversationLogSummary{
		RecordCount:  200000,
		StorageBytes: 6 << 30,
	})

	require.Equal(t, "sqlite", recommendation.DatabaseType)
	require.Equal(t, "sqlite_parameter_limit", recommendation.Reason)
	require.True(t, recommendation.SQLiteLimited)
	require.Equal(t, 7000, recommendation.ScanBatchSize)
	require.Equal(t, 900, recommendation.MarkBatchSize)
	require.Equal(t, 900, recommendation.DeleteBatchSize)
}

func TestBuildConversationExportBatchRecommendationLargeRecordBody(t *testing.T) {
	restoreDBFlags := setConversationExportRecommendationDBTypes(common.DatabaseTypeMySQL)
	defer restoreDBFlags()
	t.Setenv("LOG_SQL_DSN", "")

	recommendation := BuildConversationExportBatchRecommendation(model.ConversationLogSummary{
		RecordCount:  100,
		StorageBytes: 100 * 300 * 1024,
	})

	require.Equal(t, "mysql", recommendation.DatabaseType)
	require.Equal(t, "large", recommendation.Level)
	require.Equal(t, "large_record_body", recommendation.Reason)
	require.False(t, recommendation.SQLiteLimited)
	// Scan rows scale with ExportScanBatchMaxBytes (host-RAM adaptive default).
	require.Equal(t, recommendedScanRowsForBytes(300*1024), recommendation.ScanBatchSize)
	require.Equal(t, 3000, recommendation.MarkBatchSize)
	require.Equal(t, 3000, recommendation.DeleteBatchSize)
}

func setConversationExportRecommendationDBTypes(mainType common.DatabaseType) func() {
	previousMain := common.MainDatabaseType()
	previousLog := common.LogDatabaseType()
	common.SetDatabaseTypes(mainType, common.DatabaseTypeSQLite)
	return func() {
		common.SetDatabaseTypes(previousMain, previousLog)
	}
}

// TestExportJobLimitRecordsChunksBacklog verifies chunked export: a job with
// LimitRecords stops at the cap, completes truncated with only the capped
// records marked exported, and a follow-up incremental job (Exported=false)
// drains the remainder and finishes un-truncated — the chain terminates.
func TestExportJobLimitRecordsChunksBacklog(t *testing.T) {
	setupConversationExportJobTestDB(t)
	now := int64(1710000000)

	respReq := `{"model":"gpt-5","input":"hi"}`
	respResp := `{"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}],"usage":{"total_tokens":3}}`
	for i := 0; i < 6; i++ {
		require.NoError(t, model.CreateConversationLog(&model.ConversationLog{
			CreatedAt:        now + int64(i),
			SessionId:        "sess_" + strconv.Itoa(i),
			Provider:         "test",
			RequestPath:      "/v1/responses",
			RelayFormat:      "openai_responses",
			RequestBody:      respReq,
			ResponseBody:     respResp,
			RequestTime:      now + int64(i),
			ResponseTime:     now + int64(i) + 1,
			ValidationStatus: ConversationValidationValid,
		}))
	}

	runChunk := func(jobID string, limit int64) *model.ConversationExportJob {
		t.Helper()
		filter := model.ConversationLogQuery{Exported: common.GetPointer(false)}
		filterJSON, err := common.Marshal(filter)
		require.NoError(t, err)
		outputDir := filepath.Join(t.TempDir(), jobID)
		require.NoError(t, os.MkdirAll(outputDir, 0o755))
		job := &model.ConversationExportJob{
			CreatedAt:        now,
			UpdatedAt:        now,
			JobId:            jobID,
			Mode:             conversation_log_setting.ExportModeAPIHijackJSONL,
			FilterJSON:       string(filterJSON),
			ShardTargetBytes: 1 << 30,
			ShardMaxBytes:    1 << 30,
			LimitRecords:     limit,
			Status:           model.ConversationExportJobStatusRunning,
			OutputDirectory:  outputDir,
			Trigger:          "auto",
			BatchId:          jobID,
		}
		require.NoError(t, model.CreateConversationExportJob(job))
		require.NoError(t, executeExportJob(context.Background(), job))
		fresh, err := model.GetConversationExportJobByJobID(jobID)
		require.NoError(t, err)
		return fresh
	}

	countExported := func() (exported, pending int64) {
		t.Helper()
		require.NoError(t, model.LOG_DB.Model(&model.ConversationLog{}).Where("exported_at > 0").Count(&exported).Error)
		require.NoError(t, model.LOG_DB.Model(&model.ConversationLog{}).Where("exported_at = 0").Count(&pending).Error)
		return exported, pending
	}

	// Chunk 1: cap 4 → truncated, 4 exported, 2 still pending.
	first := runChunk("job-chunk-1", 4)
	require.True(t, first.Truncated, "job hitting its record cap must be marked truncated")
	require.EqualValues(t, 4, first.ExportedRecords)
	exported, pending := countExported()
	require.EqualValues(t, 4, exported)
	require.EqualValues(t, 2, pending)

	// Chunk 2: same cap, only 2 records remain → drains and ends un-truncated.
	second := runChunk("job-chunk-2", 4)
	require.False(t, second.Truncated, "job that drains the backlog must not be truncated")
	require.EqualValues(t, 2, second.ExportedRecords)
	exported, pending = countExported()
	require.EqualValues(t, 6, exported)
	require.EqualValues(t, 0, pending)
}

func setupConversationExportJobTestDB(t *testing.T) {
	t.Helper()
	previous := model.LOG_DB
	mainType, logType := common.MainDatabaseType(), common.LogDatabaseType()
	dialect := common.DatabaseTypeSQLite
	var dialector gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "conversation-export-job.db"))
	switch os.Getenv("TEST_CONVERSATION_DB_DIALECT") {
	case "mysql":
		require.NotEmpty(t, os.Getenv("TEST_MYSQL_DSN"))
		dialect = common.DatabaseTypeMySQL
		dialector = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
	case "postgres":
		require.NotEmpty(t, os.Getenv("TEST_POSTGRES_DSN"))
		dialect = common.DatabaseTypePostgreSQL
		dialector = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
	case "", "sqlite":
	default:
		t.Fatal("unsupported TEST_CONVERSATION_DB_DIALECT")
	}
	db, err := gorm.Open(dialector, &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	// Cancelling a sender during a query can discard the physical connection.
	// Bind the private database/schema on EVERY connection, not with a one-off
	// USE/SET that would let a reconnect fall back to the supplied database.
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	schema := fmt.Sprintf("conversation_export_%d", time.Now().UnixNano())
	admin := db
	var isolated gorm.Dialector
	switch dialect {
	case common.DatabaseTypeMySQL:
		config, err := sqlmysql.ParseDSN(os.Getenv("TEST_MYSQL_DSN"))
		require.NoError(t, err)
		require.NoError(t, admin.Exec("CREATE DATABASE "+schema+" CHARACTER SET utf8mb4").Error)
		t.Cleanup(func() { require.NoError(t, admin.Exec("DROP DATABASE "+schema).Error) })
		config.DBName = schema
		isolated = mysql.Open(config.FormatDSN())
	case common.DatabaseTypePostgreSQL:
		config, err := pgx.ParseConfig(os.Getenv("TEST_POSTGRES_DSN"))
		require.NoError(t, err)
		require.NoError(t, admin.Exec("CREATE SCHEMA "+schema).Error)
		t.Cleanup(func() { require.NoError(t, admin.Exec("DROP SCHEMA "+schema+" CASCADE").Error) })
		config.RuntimeParams["search_path"] = schema
		isolated = postgres.New(postgres.Config{Conn: stdlib.OpenDB(*config)})
	}
	if isolated != nil {
		db, err = gorm.Open(isolated, &gorm.Config{})
		require.NoError(t, err)
		pool, err := db.DB()
		require.NoError(t, err)
		pool.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = pool.Close() })
	}
	require.NoError(t, db.AutoMigrate(&model.ConversationLog{}, &model.ConversationExportJob{}, &model.ConversationS3UploadLog{}, &model.ConversationDailyVolume{}))
	model.LOG_DB = db
	common.SetDatabaseTypes(mainType, dialect)
	model.InvalidateConversationLogStatsCache()
	t.Cleanup(func() {
		model.LOG_DB = previous
		common.SetDatabaseTypes(mainType, logType)
		model.InvalidateConversationLogStatsCache()
	})
}

func readGzipBytes(t *testing.T, gzPath string) []byte {
	t.Helper()

	file, err := os.Open(gzPath)
	require.NoError(t, err)
	defer file.Close()

	gz, err := gzip.NewReader(file)
	require.NoError(t, err)
	defer gz.Close()

	body, err := io.ReadAll(gz)
	require.NoError(t, err)
	return body
}

func TestBuildExportJobOutputDirNameUsesModeTimestampAndShortID(t *testing.T) {
	name := buildExportJobOutputDirName("session_jsonl", 1710000000, "7810a11e-e779-4f09-ad73-a4e090874a65")

	require.Equal(t, "session_jsonl-20240309T160000-7810a11e", name)
}

func TestExportJobCreateRequestAcceptsSnakeCaseFilter(t *testing.T) {
	var req ExportJobCreateRequest
	err := common.Unmarshal([]byte(`{
		"mode":"session_jsonl",
		"filter":{
			"start_timestamp":1710000000,
			"end_timestamp":1710003600,
			"channel_id":7,
			"token_name":"prod-token",
			"validation_status":"valid",
			"exported":false
		}
	}`), &req)

	require.NoError(t, err)
	require.EqualValues(t, 1710000000, req.Filter.StartTime)
	require.EqualValues(t, 1710003600, req.Filter.EndTime)
	require.Equal(t, 7, req.Filter.ChannelId)
	require.Equal(t, "prod-token", req.Filter.TokenName)
	require.Equal(t, "valid", req.Filter.ValidationStatus)
	require.NotNil(t, req.Filter.Exported)
	require.False(t, *req.Filter.Exported)
}

func TestSessionSpoolDedupRemovesD1D2AndD3WithoutLoadingBodies(t *testing.T) {
	dir := t.TempDir()
	spool, err := newSessionExportSpool(dir)
	require.NoError(t, err)

	longMessages := []SessionMessage{
		{Role: "user", Content: nullableString("a")},
		{Role: "assistant", Content: nullableString("b")},
		{Role: "user", Content: nullableString("c")},
		{Role: "assistant", Content: nullableString("d")},
	}
	d2SubsequenceMessages := []SessionMessage{
		{Role: "assistant", Content: nullableString("b")},
		{Role: "user", Content: nullableString("c")},
		{Role: "assistant", Content: nullableString("different tail")},
	}
	d3ParentMessages := []SessionMessage{
		{Role: "user", Content: nullableString("parent")},
		{Role: "assistant", ToolCalls: []SessionToolCall{
			{Name: "Read", Arguments: `{"file_path":"a.go"}`, CallID: "call_1"},
			{Name: "Read", Arguments: `{"file_path":"b.go"}`, CallID: "call_2"},
			{Name: "Read", Arguments: `{"file_path":"c.go"}`, CallID: "call_3"},
		}},
	}
	d3ChildMessages := []SessionMessage{
		{Role: "user", Content: nullableString("child with unrelated text")},
		{Role: "assistant", ToolCalls: []SessionToolCall{
			{Name: "Write", Arguments: `{"file_path":"x.go"}`, CallID: "call_1"},
			{Name: "Write", Arguments: `{"file_path":"y.go"}`, CallID: "call_2"},
			{Name: "Write", Arguments: `{"file_path":"z.go"}`, CallID: "call_3"},
		}},
	}

	for i, candidate := range []sessionCandidate{
		sessionCandidateForMessages(longMessages),
		sessionCandidateForMessages(longMessages),
		sessionCandidateForMessages(d2SubsequenceMessages),
		sessionCandidateForMessages(d3ParentMessages),
		sessionCandidateForMessages(d3ChildMessages),
	} {
		candidate.RecordIDs = []int{i + 1}
		switch i {
		case 0, 1:
			candidate.DataKind = conversationDataKindResponses
		case 2:
			candidate.DataKind = conversationDataKindMessages
		default:
			candidate.DataKind = conversationDataKindCompletions
		}
		require.NoError(t, spool.appendCandidate(candidate))
	}
	require.NoError(t, spool.close())

	summary := ConversationExportSummary{RejectedSessionsByReason: map[string]int64{}}
	result, err := dedupeSessionSpool(context.Background(), spool.metaPath, &summary)
	require.NoError(t, err)

	require.Equal(t, 1, result.DuplicateRemoved)
	require.Equal(t, 2, result.SubsequenceRemoved)
	require.Len(t, result.Keep, 2)
	require.EqualValues(t, 1, summary.RejectedSessionsByReason["exact_duplicate"])
	require.EqualValues(t, 1, summary.RejectedSessionsByReason["message_subsequence_duplicate"])
	require.EqualValues(t, 1, summary.RejectedSessionsByReason["tool_id_subsequence_duplicate"])
	require.EqualValues(t, 1, result.ByKind[conversationDataKindResponses].Exported)
	require.EqualValues(t, 1, result.ByKind[conversationDataKindResponses].ExactDuplicateRemoved)
	require.EqualValues(t, 1, result.ByKind[conversationDataKindMessages].MessageSubsequenceRemoved)
	require.EqualValues(t, 1, result.ByKind[conversationDataKindCompletions].Exported)
	require.EqualValues(t, 1, result.ByKind[conversationDataKindCompletions].ToolIDSubsequenceRemoved)
}

func TestBuildConversationExportQualityReportIncludesRulesAndDedupe(t *testing.T) {
	preflight := ConversationQualityPreflightReport{
		Mode:             conversation_log_setting.ExportModeSessionJSONL,
		Scope:            "reconstructed_session",
		CandidateCount:   10,
		RequiredPassRate: 0.95,
		H1: ConversationQualityMetric{
			CandidateCount:   10,
			PassedCount:      9,
			FailedCount:      1,
			PassRate:         0.9,
			RequiredPassRate: 0.95,
			Pass:             false,
		},
		H2: ConversationQualityMetric{
			CandidateCount:   10,
			PassedCount:      10,
			PassRate:         1,
			RequiredPassRate: 0.95,
			Pass:             true,
		},
		H3: ConversationQualityMetric{
			CandidateCount:   10,
			PassedCount:      10,
			PassRate:         1,
			RequiredPassRate: 0.95,
			Pass:             true,
		},
		H4: ConversationQualityMetric{
			CandidateCount:   10,
			PassedCount:      10,
			PassRate:         1,
			RequiredPassRate: 0.95,
			Pass:             true,
		},
	}
	summary := ConversationExportSummary{
		RejectedSessionsByReason: map[string]int64{
			"exact_duplicate":               1,
			"message_subsequence_duplicate": 2,
			"tool_id_subsequence_duplicate": 1,
		},
		DuplicateRemovedCount:   1,
		SubsequenceRemovedCount: 3,
	}

	report := buildConversationExportQualityReport(
		conversation_log_setting.ExportModeSessionJSONL,
		preflight,
		summary,
		6,
		map[string]sessionExportQualityGroup{
			conversationDataKindResponses: {
				Preflight:        preflight,
				Summary:          summary,
				ExportedSessions: 6,
			},
		},
	)

	require.NotNil(t, report)
	require.EqualValues(t, 10, report.CandidateCount)
	require.EqualValues(t, 6, report.ExportedSessions)
	require.Len(t, report.Rules, 6)
	require.Equal(t, "h1", report.Rules[0].Key)
	require.False(t, report.Rules[0].Pass)
	require.EqualValues(t, 3, report.Rules[4].RemovedCount)
	require.EqualValues(t, 1, report.Rules[5].RemovedCount)
	require.Len(t, report.Groups, 1)
	require.Equal(t, conversationDataKindResponses, report.Groups[0].Kind)
	require.Equal(t, "Responses", report.Groups[0].KindLabel)
	require.EqualValues(t, 10, report.Groups[0].CandidateCount)
}

func TestSessionBucketRebuildKeepsInterleavedSessionComplete(t *testing.T) {
	dir := t.TempDir()
	manager, err := newSessionBucketWriterManager(dir)
	require.NoError(t, err)

	requestBody := `{
		"model":"gpt-5",
		"messages":[
			{"role":"user","content":"read main.go"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_read","type":"function","function":{"name":"Read","arguments":"{\"file_path\":\"/repo/main.go\"}"}}]},
			{"role":"tool","tool_call_id":"call_read","content":"package main"},
			{"role":"user","content":"summarize it"}
		],
		"tools":[{"type":"function","function":{"name":"Read","description":"Reads a file.","parameters":{"type":"object","properties":{"file_path":{"type":"string"}},"required":["file_path"]}}}]
	}`
	responseBody := `{"choices":[{"message":{"role":"assistant","content":"It is a Go entrypoint."},"finish_reason":"stop"}],"usage":{"total_tokens":10}}`
	for _, record := range []sessionBucketRecord{
		{ID: 1, SessionID: "sess_interleaved", Provider: "openai", RequestPath: "/v1/responses", RelayFormat: "openai_responses", RequestBody: requestBody, ResponseBody: responseBody, RequestTime: 100, ResponseTime: 110},
		{ID: 2, SessionID: "sess_other", Provider: "openai", RequestPath: "/v1/responses", RelayFormat: "openai_responses", RequestBody: requestBody, ResponseBody: responseBody, RequestTime: 120, ResponseTime: 130},
		{ID: 3, SessionID: "sess_interleaved", Provider: "openai", RequestPath: "/v1/responses", RelayFormat: "openai_responses", RequestBody: requestBody, ResponseBody: responseBody, RequestTime: 1000000, ResponseTime: 1000010},
	} {
		require.NoError(t, manager.append(record))
	}
	require.NoError(t, manager.closeAll())

	spool, err := newSessionExportSpool(dir)
	require.NoError(t, err)
	summary := ConversationExportSummary{RejectedSessionsByReason: map[string]int64{}}
	qualityAcc := newQualityPreflightAccumulator(conversation_log_setting.ExportModeSessionJSONL)
	totalSessions, err := buildSessionSpoolFromBuckets(context.Background(), manager.sortedPaths(), spool, &summary, nil, qualityAcc, nil, nil, newEmptyBatchSessionToolPool())
	require.NoError(t, err)
	require.NoError(t, spool.close())
	require.EqualValues(t, 2, totalSessions)
	qualityReport := qualityAcc.finalize()
	require.EqualValues(t, 2, qualityReport.CandidateCount)
	require.EqualValues(t, 2, qualityReport.H1.PassedCount)

	metaFile, err := os.Open(spool.metaPath)
	require.NoError(t, err)
	defer metaFile.Close()
	reader := bufio.NewReader(metaFile)
	foundCompleteSession := false
	for {
		line, err := readJSONLLine(reader)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		var meta sessionSpoolMeta
		require.NoError(t, common.Unmarshal(line, &meta))
		if len(meta.RecordIDs) == 2 && meta.RecordIDs[0] == 1 && meta.RecordIDs[1] == 3 {
			foundCompleteSession = true
		}
	}
	require.True(t, foundCompleteSession)
}
