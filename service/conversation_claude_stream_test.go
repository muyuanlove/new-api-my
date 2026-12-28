package service

import (
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const claudeFixture = `event: message_start
data: {"type":"message_start","message":{"id":"msg_demo","type":"message","model":"claude","role":"assistant","content":[],"usage":{"input_tokens":15,"cache_read_input_tokens":3,"output_tokens":1},"extra":false}}

data: {"type":"ping"}
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":" A","signature":""}}
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"\n B "}}
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"ABC+"}}
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"X/="}}
data: {"type":"content_block_stop","index":0}
data: {"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"Opaque=="}}
data: {"type":"content_block_stop","index":1}
data: {"type":"content_block_start","index":2,"content_block":{"type":"server_tool_use","id":"srv","name":"read","input":{},"caller":{"type":"direct"}}}
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"n\":"}}
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"9007199254740993}"}}
data: {"type":"content_block_stop","index":2}
data: {"type":"content_block_start","index":3,"content_block":{"type":"web_search_tool_result","tool_use_id":"srv","content":[{"encrypted_content":"opaque"}]}}
data: {"type":"content_block_stop","index":3}
data: {"type":"content_block_start","index":4,"content_block":{"type":"text","text":"Hi","citations":null}}
data: {"type":"content_block_delta","index":4,"delta":{"type":"text_delta","text":" "}}
data: {"type":"content_block_delta","index":4,"delta":{"type":"citations_delta","citation":{"type":"char_location","start_char_index":0}}}
data: {"type":"content_block_stop","index":4}
data: {"type":"content_block_start","index":5,"content_block":{"type":"thinking","thinking":"","signature":"other"}}
data: {"type":"content_block_stop","index":5}
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null,"container":{"id":"abc"}},"usage":{"output_tokens":12}}
data: {"type":"message_stop"}`

func TestClaudeStreamPreservesMessage(t *testing.T) {
	body, reasons := reconstructResponseBody("anthropic", []byte(claudeFixture), true)
	require.Empty(t, reasons)
	want := `{"id":"msg_demo","type":"message","model":"claude","role":"assistant","extra":false,
 "stop_reason":"end_turn","stop_sequence":null,"container":{"id":"abc"},
 "usage":{"input_tokens":15,"cache_read_input_tokens":3,"output_tokens":12},"content":[
 {"type":"thinking","thinking":" A\n B ","signature":"ABC+X/="},
 {"type":"redacted_thinking","data":"Opaque=="},
 {"type":"server_tool_use","id":"srv","name":"read","caller":{"type":"direct"},"input":{"n":9007199254740993}},
 {"type":"web_search_tool_result","tool_use_id":"srv","content":[{"encrypted_content":"opaque"}]},
 {"type":"text","text":"Hi ","citations":[{"type":"char_location","start_char_index":0}]},
 {"type":"thinking","thinking":"","signature":"other"}]}`
	expected, err := common.DecodeUniqueJSON([]byte(want))
	require.NoError(t, err)
	actual, err := common.DecodeUniqueJSON([]byte(body))
	require.NoError(t, err)
	assert.Equal(t, expected, actual)
	assert.Contains(t, body, "9007199254740993")
}

func TestClaudeStreamEstimatedTokens(t *testing.T) {
	// The estimate is event metadata, not message content or billable usage.
	// An estimate can follow an opaque redacted block without adding any text.
	const first = `{"type":"thinking_delta","thinking":"\n B "}`
	const replacement = `{"type":"thinking_delta","thinking":"\n B ","estimated_tokens":null}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"","estimated_tokens":150}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"","estimated_tokens":0}`
	const closeRedacted = `data: {"type":"content_block_stop","index":1}`
	const redacted = `data: {"type":"content_block_delta","index":1,"delta":{"type":"thinking_delta","thinking":"","estimated_tokens":300}}

`
	raw := strings.Replace(claudeFixture, first, replacement, 1)
	raw = strings.Replace(raw, closeRedacted, redacted+closeRedacted, 1)
	want, issues := reconstructResponseBody("anthropic", []byte(claudeFixture), true)
	require.Empty(t, issues)
	t.Run("preserve signed and redacted blocks", func(t *testing.T) {
		body, reasons := reconstructResponseBody("anthropic", []byte(raw), true)
		require.Empty(t, reasons)
		require.Equal(t, want, body)
	})
	t.Run("empty thinking with estimate-only updates", func(t *testing.T) {
		empty := strings.NewReplacer(`"thinking":" A"`, `"thinking":""`, `"thinking":"\n B "`, `"thinking":""`).Replace(raw)
		got, reasons := reconstructResponseBody("anthropic", []byte(empty), true)
		require.Empty(t, reasons)
		expected := strings.Replace(want, `"thinking":" A\n B "`, `"thinking":""`, 1)
		require.NotEqual(t, want, expected)
		require.Equal(t, expected, got)
	})
	t.Run("capture, store, and export", func(t *testing.T) {
		setupConversationExportJobTestDB(t)
		restoreConversationLogTestSettings(t)
		old := common.ConversationLogStoreConfigured
		t.Cleanup(func() { common.ConversationLogStoreConfigured = old })
		common.ConversationLogStoreConfigured = true
		updateConversationLogTestSettings(t, map[string]string{"capture_enabled": "true", "async_write_enabled": "false", "retain_original_bodies": "false"})
		waitConversationLogCapacityStatus(t)
		captureSFTPRequest(t, 1, types.RelayFormatClaude, "claude", "/v1/messages", `{"model":"claude","stream":true,"messages":`+testSFTPClaude+`}`, raw, true)
		var row model.ConversationLog
		require.NoError(t, model.LOG_DB.First(&row).Error)
		require.Equal(t, ConversationValidationValid, row.ValidationStatus)
		require.Equal(t, want, row.ResponseBody)
		require.Empty(t, row.UpstreamResponseBodyRaw)
		var usage struct {
			Estimates common.RawMessage `json:"claude_thinking_estimates"`
		}
		require.NoError(t, common.UnmarshalJsonStr(row.UsageJSON, &usage))
		require.JSONEq(t, `{"0":[null,150,0],"1":[300]}`, string(usage.Estimates))
		var out strings.Builder
		ids, _, err := ExportConversationLogsJSONL(t.Context(), &out, model.ConversationLogQuery{}, conversation_log_setting.ExportModeAPIHijackJSONL)
		require.NoError(t, err)
		require.Equal(t, []int{row.Id}, ids)
		var exported StrictAPIRecord
		require.NoError(t, common.UnmarshalJsonStr(out.String(), &exported))
		require.Equal(t, want, exported.ResponseBody)
		require.NotContains(t, out.String(), "claude_thinking_estimates")
		require.NotContains(t, out.String(), "estimated_tokens")
	})
	for _, tc := range []struct{ name, old, updated string }{
		{"wrong estimate type", `"estimated_tokens":150`, `"estimated_tokens":"150"`},
		{"negative estimate", `"estimated_tokens":150`, `"estimated_tokens":-1`},
		{"fractional estimate", `"estimated_tokens":150`, `"estimated_tokens":0.1`},
		{"unknown field", `"estimated_tokens":150`, `"estimated_tokens":150,"extra":null`},
		{"nonempty redacted text", `"thinking":"","estimated_tokens":300`, `"thinking":"other","estimated_tokens":300`},
		{"signature extension", `"signature":"ABC+"`, `"signature":"ABC+","estimated_tokens":150`},
		{"unsigned thinking", `"signature_delta","signature"`, `"thinking_delta","thinking"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withError := strings.ReplaceAll(raw, tc.old, tc.updated)
			require.NotEqual(t, raw, withError)
			body, reasons := reconstructResponseBody("anthropic", []byte(withError), true)
			require.NotEmpty(t, reasons)
			require.Empty(t, body)
		})
	}
}

func TestClaudeStreamNoSilentLoss(t *testing.T) {
	for _, last := range []string{
		`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"wrong-block"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}","extra":"unhandled"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{"}}`,
		`{"type":"content_block_delta","index":1,"delta":{"type":"signature_delta","signature":"x"}}`,
		`{"type":"error","error":{"type":"overloaded_error"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"future_delta","opaque":"x"}}`,
		`{"type":"message_delta",`,
	} {
		body, reasons := reconstructResponseBody("anthropic", []byte(strings.Join([]string{
			`data: {"type":"message_start","message":{"id":"msg_test"}}`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","input":{}}}`,
			"data: " + last,
			`data: {"type":"message_stop"}`,
		}, "\n\n")), true)
		assert.NotEmpty(t, reasons, last)
		assert.Empty(t, body)
	}
}

func TestClaudeStreamTrainingExport(t *testing.T) {
	setupConversationExportJobTestDB(t)
	restoreConversationLogTestSettings(t)
	old := common.ConversationLogStoreConfigured
	t.Cleanup(func() { common.ConversationLogStoreConfigured = old })
	common.ConversationLogStoreConfigured = true
	updateConversationLogTestSettings(t, map[string]string{"capture_enabled": "true", "async_write_enabled": "false", "retain_original_bodies": "false"})
	waitConversationLogCapacityStatus(t)
	bad := strings.Replace(claudeFixture, "9007199254740993}", "9007199254740993", 1)
	history := strings.Replace(testSFTPClaude, `"input":{}`, `"input":{"n":9007199254740993}`, 1)
	for _, raw := range []string{claudeFixture, bad} {
		captureSFTPRequest(t, 1, types.RelayFormatClaude, "claude", "/v1/messages", `{"model":"claude","stream":true,"messages":`+history+`}`, raw, true)
	}
	var logs []model.ConversationLog
	require.NoError(t, model.LOG_DB.Order("id ASC").Find(&logs).Error)
	require.Len(t, logs, 2)
	assert.Empty(t, logs[0].UpstreamResponseBodyRaw)
	assert.Equal(t, bad, logs[1].UpstreamResponseBodyRaw)
	assert.Empty(t, logs[1].ResponseBody)
	var out strings.Builder
	ids, _, err := ExportConversationLogsJSONL(t.Context(), &out, model.ConversationLogQuery{}, conversation_log_setting.ExportModeAPIHijackJSONL)
	require.NoError(t, err)
	require.Equal(t, []int{logs[0].Id}, ids)
	var record StrictAPIRecord
	require.NoError(t, common.Unmarshal([]byte(out.String()), &record))
	assert.Contains(t, logs[0].RequestBody, "9007199254740993")
	assert.Contains(t, record.RequestBody, "9007199254740993")
	assert.Equal(t, logs[0].ResponseBody, record.ResponseBody)
	assert.Contains(t, record.ResponseBody, "ABC+X/=")
	assert.Contains(t, record.ResponseBody, "Opaque==")
}

func TestClaudeStreamInterrupted(t *testing.T) {
	raw, _, ok := strings.Cut(claudeFixture, `data: {"type":"message_delta"`)
	require.True(t, ok)
	body, reasons := reconstructResponseBody("anthropic", []byte(raw), true)
	assert.Empty(t, body)
	assert.NotEmpty(t, reasons)
}

func TestClaudeStreamIntegrity(t *testing.T) {
	for _, tc := range []struct{ name, old, new string }{
		{"unsigned", `"signature_delta","signature"`, `"thinking_delta","thinking"`},
		{"replay", `"signature":"X/="`, `"signature":"ABC+"`},
		{"unclosed", `data: {"type":"content_block_stop","index":0}`, ""},
		{"interrupted", `data: {"type":"message_stop"}`, ""},
		{"missing final reason", `"stop_reason":"end_turn"`, `"stop_reason":null`},
		{"truncated", "end_turn", "max_tokens"},
		{"context limit", "end_turn", "model_context_window_exceeded"},
		{"refused", "end_turn", "refusal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.ReplaceAll(claudeFixture, tc.old, tc.new)
			require.NotEqual(t, claudeFixture, raw)
			body, reasons := reconstructResponseBody("anthropic", []byte(raw), true)
			require.NotEmpty(t, reasons)
			assert.Empty(t, body)
		})
	}
	raw := strings.Replace(claudeFixture, `"type":"message_stop"`, `"type":"message_stop","id":"evt_terminal"`, 1)
	body, reasons := reconstructResponseBody("anthropic", []byte(raw), true)
	require.Empty(t, reasons)
	assert.Contains(t, body, `"id":"msg_demo"`)
	assert.NotContains(t, body, "evt_terminal")
}

func TestClaudeStreamToolFillKeepsHistory(t *testing.T) {
	const history = `[{"role":"assistant","content":[{"type":"thinking","thinking":" hi ","signature":"ABC+/="},{"type":"tool_use","id":"c1","name":"lookup_target_profile","input":{"n":9007199254740993,"ratio":1.230000000000000000001}}]}]`
	const req = `{"model":"claude","messages":` + history + `,"tools":[{"name":"existing","input_schema":{"type":"object","minimum":9007199254740995}}]}`
	const source = `{"tools":[{"name":"lookup_target_profile","description":"Find target","input_schema":{"type":"object","properties":{"n":{"type":"integer","maximum":9007199254740997}}}}]}`
	pool := newSessionToolPool()
	pool.addRequestBody("anthropic", source)
	for _, result := range []string{completeConversationRequestBody("anthropic", req, "{}", source), applyCrossSessionToolFill("anthropic", req, nil, pool)} {
		assert.Contains(t, result, history)
		assert.Contains(t, result, "Find target")
		assert.Contains(t, result, "9007199254740995")
		assert.Contains(t, result, "9007199254740997")
	}
}
