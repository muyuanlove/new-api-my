package monthdelivery

import (
	"bytes"
	"slices"
	"strings"

	"github.com/QuantumNous/new-api/common"
)

// All previously accepted records remain eligible. Keep the queue scope.
const trajectoryVersion = "month-trajectory-v1"

// Only use provider hints to select metadata and applicable proof checks.
// Do not alter the actual model name in the request, reply or metadata.
func modelLeaf(model string) string {
	name := strings.ToLower(strings.TrimSpace(model))
	return name[strings.LastIndexByte(name, '/')+1:]
}

// PlatformForRequest describes the wire format, not a model allowlist.
// For compatible chat endpoints, retain known provider hints. An unfamiliar
// model on an OpenAI-compatible endpoint is still a valid chat trajectory.
func PlatformForRequest(format, model string) string {
	switch format {
	case "gemini":
		return "ai_studio"
	case "claude":
		return "anthropic"
	case "openai_responses":
		return "openai"
	}
	name := modelLeaf(model)
	switch {
	case strings.HasPrefix(name, "claude-"):
		return "anthropic"
	case strings.HasPrefix(name, "gemini-"):
		return "ai_studio"
	default:
		return "openai"
	}
}

type object = map[string]any

func asObject(v any) object { o, _ := v.(object); return o }
func list(v any) []any      { a, _ := v.([]any); return a }
func text(v any) string     { s, _ := v.(string); return s }
func nonblank(v any) bool   { return strings.TrimSpace(text(v)) != "" }

// A tool result, message split, test ping or SSE chunk is never a new
// human turn. Require at least one previous exchange followed by a new user
// request; the response checks below establish the current reply.
func userText(v any) bool {
	s := strings.ToLower(strings.Trim(strings.TrimSpace(text(v)), "。!！?？."))
	switch s {
	case "", "ping", "pong", "health", "healthcheck", "health check", "test", "testing", "ok", "测活", "测试", "测试连接", "连接测试":
		return false
	}
	return true
}

func userTurn(m object, protocol string) bool {
	if m["role"] != "user" {
		return false
	}
	if protocol == "VERTEX" {
		for _, x := range list(m["parts"]) {
			if userText(asObject(x)["text"]) {
				return true
			}
		}
		return false
	}
	if userText(m["content"]) {
		return true
	}
	for _, x := range list(m["content"]) {
		part := asObject(x)
		if (part["type"] == "input_text" || part["type"] == "text") && userText(part["text"]) {
			return true
		}
	}
	return false
}

// Count human turns, not assistant tool continuations. For example,
// user → reply → user → call → result → current reply is two turns.
// user → call → result → call → result → current reply is only one.
func historyCheck(items []any, protocol string) string {
	var turns int
	var answered, paired, lastProbe bool
	calls := map[string]string{}
	for _, raw := range items {
		m := asObject(raw)
		if userTurn(m, protocol) {
			if turns == 0 || answered {
				turns++
			}
			answered, lastProbe = false, false
		} else if m["role"] == "user" && (hasText(m["content"]) || protocol == "VERTEX" && geminiBody(m, false)) {
			// A health check may be appended to an otherwise eligible history.
			// A tool result alone has no user text and never sets this flag.
			lastProbe = true
		}
		if turns == 0 {
			continue
		}
		if !paired && matchAgentStep(m, protocol, calls) {
			paired = true
		}
		switch protocol {
		case "VERTEX":
			answered = answered || m["role"] == "model" && geminiBody(m, true)
		case "OPENAI_RESPONSES":
			answered = answered || m["role"] == "assistant" && hasReply(m) || m["role"] == nil && functionCall(m)
		default:
			answered = answered || (m["role"] == "assistant" && hasReply(m))
		}
	}
	if turns < 2 {
		return "rounds"
	}
	if lastProbe {
		return "bulk"
	}
	if !paired {
		return "agent"
	}
	return ""
}

// Match an actual call to a later output in the same history, not a tool
// definition or user text. Gemini supports names when both IDs are absent.
func matchAgentStep(m object, protocol string, calls map[string]string) bool {
	switch protocol {
	case "OPENAI_RESPONSES":
		if role := m["role"]; role != nil && role != "assistant" {
			return false
		}
		id := text(m["call_id"])
		if !nonblank(id) {
			return false
		}
		switch m["type"] {
		case "function_call", "custom_tool_call":
			if nonblank(m["name"]) {
				calls[id] = text(m["type"]) + "_output"
			}
		case "shell_call", "apply_patch_call", "local_shell_call":
			if m["action"] != nil {
				calls[id] = text(m["type"]) + "_output"
			}
		case "function_call_output", "custom_tool_call_output", "shell_call_output", "apply_patch_call_output", "local_shell_call_output":
			return calls[id] == m["type"] && toolOutput(m["output"])
		}
	case "ANTHROPIC":
		for _, x := range list(m["content"]) {
			block := asObject(x)
			if m["role"] == "assistant" && (block["type"] == "tool_use" || block["type"] == "server_tool_use") && nonblank(block["id"]) && nonblank(block["name"]) {
				calls[text(block["id"])] = text(block["type"])
			}
			call := calls[text(block["tool_use_id"])]
			if (m["role"] == "user" && block["type"] == "tool_result" && call == "tool_use" || m["role"] == "assistant" && strings.HasSuffix(text(block["type"]), "_tool_result") && call == "server_tool_use") && toolOutput(block["content"]) {
				return true
			}
		}
	case "OPENAI":
		switch m["role"] {
		case "assistant":
			for _, x := range list(m["tool_calls"]) {
				call := asObject(x)
				if nonblank(call["id"]) && functionCall(call) {
					calls[text(call["id"])] = "tool"
				}
			}
			if name := asObject(m["function_call"])["name"]; nonblank(name) {
				calls[text(name)] = "function"
			}
		case "tool":
			return calls[text(m["tool_call_id"])] == "tool" && toolOutput(m["content"])
		case "function":
			return calls[text(m["name"])] == "function" && toolOutput(m["content"])
		}
	case "VERTEX":
		for _, x := range list(m["parts"]) {
			part := asObject(x)
			if m["role"] == "model" {
				call := asObject(part["functionCall"])
				if name := text(call["name"]); nonblank(name) {
					calls[geminiCallKey(call)] = name
				}
			} else if m["role"] == "user" || m["role"] == "function" {
				result := asObject(part["functionResponse"])
				if nonblank(result["name"]) && calls[geminiCallKey(result)] == result["name"] && toolOutput(result["response"]) {
					return true
				}
			}
		}
	}
	return false
}

func geminiCallKey(call object) string {
	if nonblank(call["id"]) {
		return "id:" + text(call["id"])
	}
	return "name:" + text(call["name"])
}

func toolOutput(v any) bool {
	switch x := v.(type) {
	case []any:
		return slices.ContainsFunc(x, toolOutput)
	case object:
		switch x["type"] {
		case "input_text", "output_text", "text":
			return nonblank(x["text"])
		}
		return len(x) > 0
	default:
		return nonblank(v)
	}
}

func geminiBody(content object, allowCall bool) bool {
	for _, raw := range list(content["parts"]) {
		part := asObject(raw)
		if (nonblank(part["text"]) && part["thought"] != true) || allowCall && nonblank(asObject(part["functionCall"])["name"]) {
			return true
		}
	}
	return false
}

func hasText(v any) bool {
	if nonblank(v) {
		return true
	}
	for _, x := range list(v) {
		m := asObject(x)
		switch m["type"] {
		case "input_text", "output_text", "text":
			if nonblank(m["text"]) {
				return true
			}
		}
	}
	return false
}

func functionCall(m object) bool {
	switch m["type"] {
	case "function_call", "tool_use", "custom_tool_call":
		return nonblank(m["name"])
	}
	return nonblank(asObject(m["function"])["name"])
}

func hasReply(m object) bool {
	if hasText(m["content"]) || functionCall(m) {
		return true
	}
	for _, entries := range [][]any{list(m["content"]), list(m["tool_calls"])} {
		for _, x := range entries {
			if functionCall(asObject(x)) {
				return true
			}
		}
	}
	return false
}

func hasMedia(v any) bool {
	switch m := v.(type) {
	case object:
		switch m["type"] {
		case "image", "input_image", "image_url", "output_image", "input_audio", "output_audio", "audio", "video", "video_url", "input_file", "file", "document", "computer_screenshot", "image_generation", "image_generation_call":
			return true
		}
		for k, child := range m {
			switch k {
			case "input_schema", "parameters", "json_schema":
				continue // tool schemas can describe media without transmitting any
			case "image_url", "images", "input_audio", "audio", "video_url", "file_data", "file_id", "inline_data", "inlineData":
				if child != nil {
					return true
				}
			case "modalities":
				for _, item := range list(child) {
					if item != "text" {
						return true
					}
				}
			}
			if hasMedia(child) {
				return true
			}
		}
	case []any:
		return slices.ContainsFunc(m, hasMedia)
	case string:
		if strings.Contains(m, ";base64,") && strings.Contains(m, "data:") {
			return true
		}
	}
	return false
}

func gptSettings(req object) bool {
	store, ok := req["store"].(bool)
	if !ok || store || !nonblank(req["prompt_cache_key"]) || !slices.Contains(list(req["include"]), any("reasoning.encrypted_content")) {
		return false
	}
	if req["previous_response_id"] != nil || req["conversation"] != nil {
		return false // no remote history lookup or invented context
	}
	if raw := req["reasoning"]; raw != nil {
		reasoning := asObject(raw)
		if reasoning == nil {
			return false
		}
		if mode, provided := reasoning["mode"]; provided && !nonblank(mode) {
			return false
		}
		if effort, provided := reasoning["effort"]; provided {
			switch effort {
			case "none", "minimal", "low", "medium", "high", "xhigh", "max":
			default:
				return false
			}
		}
	}
	for _, entry := range list(req["input"]) {
		item := asObject(entry)
		if item["type"] == "item_reference" || item["type"] == "reasoning" && !nonblank(item["encrypted_content"]) {
			return false
		}
	}
	return true
}

type trajectoryCheck struct {
	gptProof, claudeProof              bool
	meta                               Metadata
	stream                             bool
	replied, finished, signed, started bool
	thinking                           map[string]bool
	reasoningIDs                       map[string]struct{}
	reasoningAdded, reasoningDone      int
}

// Provider metadata often serializes boolean flags as strings.
func nonInteractive(attrs object) bool {
	if attrs["batch_id"] != nil || attrs["custom_id"] != nil || attrs["requests"] != nil || attrs["batch"] != nil {
		return true
	}
	for _, k := range []string{"synthetic", "is_synthetic", "is_test", "is_batch", "is_probe", "is_health_check"} {
		value := attrs[k]
		if value == true || numberKey(value) == "1" {
			return true
		}
		switch strings.ToLower(strings.TrimSpace(text(value))) {
		case "1", "true", "yes":
			return true
		}
	}
	return false
}

func (c *trajectoryCheck) request(req object) string {
	if c.meta.HTTPStatus < 200 || c.meta.HTTPStatus >= 300 {
		return "status_time"
	}
	if stream, ok := req["stream"]; ok && stream != c.stream {
		return "stream"
	}
	if c.gptProof && hasMedia(req) {
		return "media"
	}
	if n, provided := req["n"]; provided && numberKey(n) != "1" {
		return "bulk"
	}
	for _, attrs := range []object{req, asObject(req["metadata"]), asObject(req["client_metadata"])} {
		if nonInteractive(attrs) {
			return "bulk"
		}
	}
	history := req["messages"]
	switch c.meta.Protocol {
	case "OPENAI_RESPONSES":
		if c.gptProof && !gptSettings(req) {
			return "gpt_history"
		}
		history = req["input"]
	case "VERTEX":
		history = req["contents"]
	case "OPENAI", "ANTHROPIC":
		// Chat Completions and Messages both carry messages.
	default:
		return "protocol"
	}
	return historyCheck(list(history), c.meta.Protocol)
}

func (c *trajectoryCheck) responses(e object) string {
	out := e
	if c.stream {
		if c.finished {
			return "incomplete"
		}
		switch e["type"] {
		case "response.output_item.added", "response.output_item.done":
			item := asObject(e["item"])
			if !c.gptProof || item["type"] != "reasoning" {
				return ""
			}
			// A provisional item can have no ciphertext. Check its completed
			// counterpart by ID and also count items in streams without IDs.
			if id := text(item["id"]); id != "" {
				if c.reasoningIDs == nil {
					c.reasoningIDs = make(map[string]struct{})
				}
				c.reasoningIDs[id] = struct{}{}
			}
			if e["type"] == "response.output_item.added" {
				c.reasoningAdded++
			} else {
				c.reasoningDone++
				if !nonblank(item["encrypted_content"]) {
					return "encrypted"
				}
			}
			return ""
		case "response.completed":
			out = asObject(e["response"])
		case "response.refusal.delta", "response.refusal.done":
			return "safety"
		case "response.failed", "response.incomplete", "response.cancelled":
			return "incomplete"
		default:
			return ""
		}
	}
	if out["status"] != nil && out["status"] != "completed" || out["error"] != nil {
		return "incomplete"
	}
	confirmed := 0
	for _, x := range list(out["output"]) {
		item := asObject(x)
		if c.gptProof && item["type"] == "reasoning" {
			if !nonblank(item["encrypted_content"]) {
				return "encrypted"
			}
			delete(c.reasoningIDs, text(item["id"]))
			confirmed++
		}
		if refused(item) {
			return "safety"
		}
		if item["role"] == "assistant" && hasReply(item) || functionCall(item) {
			c.replied = true
		}
	}
	if len(c.reasoningIDs) > 0 || confirmed < max(c.reasoningAdded, c.reasoningDone) {
		return "encrypted"
	}
	c.finished = true
	return ""
}

func (c *trajectoryCheck) signedBlocks(blocks []any) string {
	for _, raw := range blocks {
		m := asObject(raw)
		if m["type"] == "thinking" {
			if !nonblank(m["signature"]) {
				return "signature"
			}
			c.signed = true
		}
	}
	return ""
}

func refused(m object) bool {
	if nonblank(m["refusal"]) || m["type"] == "refusal" {
		return true
	}
	for _, entry := range list(m["content"]) {
		if asObject(entry)["type"] == "refusal" {
			return true
		}
	}
	return false
}

func (c *trajectoryCheck) messages(e object) string {
	// Explicit refusal/truncation overrides an otherwise signed 2xx reply.
	for _, part := range []object{e, asObject(e["delta"]), asObject(e["message"])} {
		switch part["stop_reason"] {
		case "refusal", "content_filter":
			return "safety"
		case "max_tokens", "model_context_window_exceeded":
			return "incomplete"
		}
	}
	if !c.stream {
		c.finished = e["role"] == "assistant"
		c.replied = hasReply(e)
		if c.claudeProof {
			return c.signedBlocks(list(e["content"]))
		}
		return ""
	}
	// A string in a user message or an arbitrary signature-shaped event
	// does not prove that the *response* includes a signed thinking block.
	key := numberKey(e["index"])
	switch e["type"] {
	case "message_start":
		c.started = asObject(e["message"])["role"] == "assistant"
		c.thinking = map[string]bool{}
	case "content_block_start":
		block := asObject(e["content_block"])
		if c.claudeProof && block["type"] == "thinking" {
			if !c.started || key == "" {
				return "signature"
			}
			c.thinking[key] = nonblank(block["signature"])
		}
		if block["type"] == "text" && nonblank(block["text"]) || functionCall(block) {
			c.replied = true
		}
	case "content_block_delta":
		delta := asObject(e["delta"])
		switch delta["type"] {
		case "signature_delta":
			if !c.claudeProof {
				break
			}
			if _, open := c.thinking[key]; !open || !nonblank(delta["signature"]) {
				return "signature"
			}
			c.thinking[key] = true
		case "text_delta":
			c.replied = c.replied || nonblank(delta["text"])
		}
	case "content_block_stop":
		if signed, open := c.thinking[key]; open {
			if !signed {
				return "signature"
			}
			c.signed = true
			delete(c.thinking, key)
		}
	case "message_stop":
		c.finished = c.started && len(c.thinking) == 0
	}
	return ""
}

func (c *trajectoryCheck) chat(e object) string {
	if len(list(e["choices"])) > 1 {
		return "bulk"
	}
	for _, x := range list(e["choices"]) {
		choice := asObject(x)
		if index, ok := choice["index"]; ok && numberKey(index) != "0" {
			return "bulk"
		}
		m := asObject(choice["message"])
		if c.stream {
			m = asObject(choice["delta"])
		}
		if m["role"] != nil && m["role"] != "assistant" {
			return "response"
		}
		if refused(m) || choice["finish_reason"] == "content_filter" {
			return "safety"
		}
		c.replied = c.replied || hasReply(m)
		if c.claudeProof {
			for _, blocks := range [][]any{list(m["content"]), list(m["thinking_blocks"])} {
				if why := c.signedBlocks(blocks); why != "" {
					return why
				}
			}
		}
		if choice["finish_reason"] != nil {
			switch choice["finish_reason"] {
			case "stop", "tool_calls", "function_call":
				c.finished = true
			default:
				return "incomplete"
			}
		}
	}
	return ""
}

func (c *trajectoryCheck) vertex(e object) string {
	if asObject(e["promptFeedback"])["blockReason"] != nil {
		return "safety"
	}
	if len(list(e["candidates"])) > 1 {
		return "bulk"
	}
	for _, raw := range list(e["candidates"]) {
		candidate := asObject(raw)
		if index, ok := candidate["index"]; ok && numberKey(index) != "0" {
			return "bulk"
		}
		content := asObject(candidate["content"])
		if role, ok := content["role"]; ok && role != "model" {
			return "response"
		}
		c.replied = c.replied || geminiBody(content, true)
		if reason, ok := candidate["finishReason"]; ok {
			switch reason {
			case "SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII":
				return "safety"
			}
			if reason != "STOP" {
				return "incomplete"
			}
			c.finished = true
		}
	}
	return ""
}

func (c *trajectoryCheck) response(e object) string {
	if e["error"] != nil || e["type"] == "error" {
		return "incomplete"
	}
	if c.gptProof && hasMedia(e) {
		return "media"
	}
	switch c.meta.Protocol {
	case "OPENAI_RESPONSES":
		return c.responses(e)
	case "ANTHROPIC":
		return c.messages(e)
	case "OPENAI":
		return c.chat(e)
	case "VERTEX":
		return c.vertex(e)
	}
	return "protocol"
}

func (c *trajectoryCheck) finish() string {
	if !c.finished || !c.replied {
		return "incomplete"
	}
	if c.claudeProof && !c.signed {
		return "signature"
	}
	return ""
}

// Qualify applies the same checks to the authorized delivery copy used for
// capture, imports and returns. Neither the relay nor S3 consumes the result.
func (c Candidate) Qualify() (Record, string) {
	r, why := c.Convert()
	if why != "" {
		return Record{}, why
	}
	return r.screen()
}

func (r Record) screen() (Record, string) {
	name := modelLeaf(r.Meta.ModelName)
	c := trajectoryCheck{
		meta: r.Meta, stream: r.Meta.RequestMode == "STREAM",
		gptProof:    r.Meta.Protocol == "OPENAI_RESPONSES" && strings.HasPrefix(name, "gpt-"),
		claudeProof: (r.Meta.Protocol == "ANTHROPIC" || r.Meta.Protocol == "OPENAI") && strings.HasPrefix(name, "claude-"),
	}
	body, err := common.DecodeUniqueJSON(r.Request)
	req := asObject(body)
	if err != nil || req == nil {
		return Record{}, "request"
	}
	if why := c.request(req); why != "" {
		return Record{}, why
	}
	var events []object
	for line := range bytes.Lines(r.Response) {
		raw, err := common.DecodeUniqueJSON(line)
		e := asObject(raw)
		if err != nil || e == nil {
			return Record{}, "response"
		}
		if why := c.response(e); why != "" {
			return Record{}, why
		}
		events = append(events, e)
	}
	if why := c.finish(); why != "" {
		return Record{}, why
	}
	return r.mask(req, events)
}
