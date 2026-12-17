// Package monthdelivery implements the supplier's 2026-12-17 delivery format.
// It does not derive IDs from prompts or from the gateway's internal request ID.
package monthdelivery

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/klauspost/compress/s2"
)

const (
	DayLayout  = "2006-01-02"
	TimeLayout = "2006-01-02 15:04:05"
	MaxBytes   = 100 * 1024 * 1024
)

var (
	Beijing    = time.FixedZone("UTC+8", 8*3600)
	responseID = regexp.MustCompile(`^resp_[a-fA-F0-9]{40,64}$`)
	claudeID   = regexp.MustCompile(`^msg_[A-Za-z0-9][A-Za-z0-9_-]*$`)
	chatID     = regexp.MustCompile(`^chatcmpl-[A-Za-z0-9][A-Za-z0-9_-]*$`)
	geminiID   = regexp.MustCompile(`^[A-Za-z0-9_-]+={0,2}$`)
)

// IDs are also single tar path components. Never sanitize, truncate or
// generate one: metadata, the directory, and the upstream ID must agree.
// The original supplier examples use resp_ on all four protocols.
func validRequestID(proto, id string) bool {
	if len(id) == 0 || len(id) > 255 {
		return false
	}
	if strings.HasPrefix(id, "resp_") {
		return responseID.MatchString(id)
	}
	switch proto {
	case "ANTHROPIC":
		return claudeID.MatchString(id)
	case "OPENAI":
		return chatID.MatchString(id)
	case "VERTEX":
		return !strings.HasPrefix(id, "msg_") && !strings.HasPrefix(id, "chatcmpl-") && geminiID.MatchString(id)
	}
	return false
}

type Metadata struct {
	RequestID    string `json:"requestId"`
	SessionID    string `json:"sessionId"`
	RequestTime  string `json:"requestTime"`
	HTTPStatus   int    `json:"httpStatus"`
	Protocol     string `json:"protocol"`
	RequestMode  string `json:"requestMode"`
	ModelName    string `json:"modelName"`
	Platform     string `json:"platform"`
	InputTokens  int64  `json:"inputTokens"`
	OutputTokens int64  `json:"outputTokens"`
	ProviderCode string `json:"providerCode"`
}

type Candidate struct {
	Scope                              string
	Request, Response                  []byte
	SessionID, Format, Platform, Model string
	CompletedAt                        int64
	Status                             int
	Truncated, Stream                  bool
}

type Record struct {
	Meta              Metadata
	Request, Response []byte
}

func ValidPlatform(s string) bool {
	switch s {
	case "aws", "anthropic_on_aws", "anthropic", "azure", "openai", "vertex", "ai_studio":
		return true
	}
	return false
}

func protocol(format string) string {
	switch format {
	case "openai":
		return "OPENAI"
	case "openai_responses":
		return "OPENAI_RESPONSES"
	case "claude":
		return "ANTHROPIC"
	case "gemini":
		return "VERTEX"
	}
	return ""
}

func (m Metadata) Key() string {
	sum := sha256.Sum256([]byte(m.RequestID))
	return hex.EncodeToString(sum[:])
}

// Compress one private outbox item. The header and request are each one
// compact JSON line; the rest is the complete response, including all events.
func (r Record) Encode() ([]byte, error) {
	header, err := common.Marshal(r.Meta)
	if err != nil {
		return nil, err
	}
	data := make([]byte, 0, len(header)+len(r.Request)+len(r.Response)+2)
	data = append(data, header...)
	data = append(data, '\n')
	data = append(data, r.Request...)
	data = append(data, '\n')
	data = append(data, r.Response...)
	return s2.Encode(nil, data), nil
}

func Decode(data []byte) (Record, error) {
	var r Record
	raw, err := s2.Decode(nil, data)
	if err != nil {
		return r, err
	}
	header, body, ok := bytes.Cut(raw, []byte("\n"))
	if !ok || common.Unmarshal(header, &r.Meta) != nil {
		return r, errors.New("invalid delivery header")
	}
	r.Request, r.Response, ok = bytes.Cut(body, []byte("\n"))
	if !ok || len(r.Response) == 0 {
		return r, errors.New("invalid delivery body")
	}
	return r, nil
}

type usage struct {
	Input      common.RawMessage `json:"input_tokens"`
	Output     common.RawMessage `json:"output_tokens"`
	Prompt     common.RawMessage `json:"prompt_tokens"`
	Completion common.RawMessage `json:"completion_tokens"`
}

func token(values ...common.RawMessage) (int64, bool) {
	for _, v := range values {
		n, err := strconv.ParseUint(string(v), 10, 63)
		if err == nil {
			return int64(n), true
		}
	}
	return 0, false
}

type envelope struct {
	ID    common.RawMessage `json:"id"`
	Usage *usage            `json:"usage"`
}
type event struct {
	envelope
	Type        string            `json:"type"`
	ResponseID  common.RawMessage `json:"response_id"`
	Response    *envelope         `json:"response"`
	Data        common.RawMessage `json:"data"`
	Body        common.RawMessage `json:"body"`
	Message     common.RawMessage `json:"message"`
	GeminiID    common.RawMessage `json:"responseId"`
	GeminiUsage *struct {
		Prompt     common.RawMessage `json:"promptTokenCount"`
		Candidates common.RawMessage `json:"candidatesTokenCount"`
	} `json:"usageMetadata"`
}

type observed struct {
	protocol           string
	id                 string
	in, out            int64
	hasInput, hasUsage bool
}

func (o *observed) acceptID(raw common.RawMessage, proto string) bool {
	if len(raw) == 0 {
		return true
	}
	var id string
	if common.Unmarshal(raw, &id) != nil || !validRequestID(proto, id) || (o.id != "" && o.id != id) {
		return false
	}
	o.id = id
	return true
}

// Claude sends input and final cumulative output in separate events. Gemini
// may send prompt-only metadata first. Never sum cumulative counters, infer
// output from totalTokenCount or use billing estimates to fill absent fields.
func (o *observed) counters(input, output common.RawMessage) string {
	if len(input) > 0 {
		n, ok := token(input)
		if !ok {
			return "usage"
		}
		o.in, o.hasInput = n, true
	}
	if len(output) > 0 {
		n, ok := token(output)
		if !ok {
			return "usage"
		}
		o.out, o.hasUsage = n, o.hasInput
	}
	return ""
}

func (o *observed) add(data []byte, stream bool) string {
	var e event
	if len(data) == 0 || data[0] != '{' || common.Unmarshal(data, &e) != nil {
		return "response"
	}
	// Gemini's opaque native value must come from responseId, not from an
	// arbitrary id, candidate, text fragment, tool call, or gateway header.
	idKind := o.protocol
	if o.protocol == "VERTEX" {
		if !o.acceptID(e.GeminiID, o.protocol) || !o.acceptID(e.ResponseID, o.protocol) {
			return "request_id"
		}
		idKind = "OPENAI_RESPONSES" // legacy resp_ in the supplier's sample
	} else if stream && !o.acceptID(e.ResponseID, o.protocol) {
		return "request_id"
	}
	if !o.acceptID(e.ID, idKind) || (e.Response != nil && !o.acceptID(e.Response.ID, idKind)) {
		return "request_id"
	}
	if o.protocol == "VERTEX" && e.GeminiUsage != nil {
		return o.counters(e.GeminiUsage.Prompt, e.GeminiUsage.Candidates)
	}
	if o.protocol == "ANTHROPIC" && stream {
		switch e.Type {
		case "message_start":
			var message envelope
			if common.Unmarshal(e.Message, &message) != nil {
				return "response"
			}
			if !o.acceptID(message.ID, o.protocol) {
				return "request_id"
			}
			if message.Usage != nil {
				// Initial output_tokens is not the final completion count.
				return o.counters(message.Usage.Input, nil)
			}
			return ""
		case "message_delta", "message_stop":
			if e.Usage != nil {
				return o.counters(e.Usage.Input, e.Usage.Output)
			}
		}
	}
	sources := []*envelope{&e.envelope, e.Response}
	if !stream {
		for _, raw := range []common.RawMessage{e.Data, e.Body} {
			var nested envelope
			if len(raw) != 0 && raw[0] == '{' && common.Unmarshal(raw, &nested) == nil {
				sources = append(sources, &nested)
			}
		}
	}
	for _, part := range sources {
		if part == nil || part.Usage == nil {
			continue
		}
		u := part.Usage
		a, okA := token(u.Input, u.Prompt)
		b, okB := token(u.Output, u.Completion)
		if okA && okB {
			o.in, o.out, o.hasInput, o.hasUsage = a, b, true, true
			break
		}
	}
	return ""
}

func parseResponse(raw []byte, stream bool, proto string) ([]byte, observed, string) {
	o := observed{protocol: proto}
	if !utf8.Valid(raw) {
		return nil, o, "response"
	}
	if !stream {
		body := bytes.TrimSpace(raw)
		if reason := o.add(body, false); reason != "" {
			return nil, o, reason
		}
		compact, err := common.CompactJSON(body)
		if err != nil {
			return nil, o, "response"
		}
		return compact, o, ""
	}
	// Join multiline SSE data fields within an event. Never serialize event:,
	// comments, transport delimiters or [DONE] as business events.
	var result, pending bytes.Buffer
	flush := func() string {
		data := bytes.TrimSpace(pending.Bytes())
		defer pending.Reset()
		if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
			return ""
		}
		if reason := o.add(data, true); reason != "" {
			return reason
		}
		compact, err := common.CompactJSON(data)
		if err != nil {
			return "response"
		}
		result.Write(compact)
		result.WriteByte('\n')
		return ""
	}
	for line := range bytes.Lines(raw) {
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			if reason := flush(); reason != "" {
				return nil, o, reason
			}
			continue
		}
		if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			// Some upstreams omit the blank separator between two complete
			// objects. Keep those as two events without splitting multiline JSON.
			if pending.Len() > 0 && bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
				prev := bytes.TrimSpace(pending.Bytes())
				if _, err := common.CompactJSON(prev); err == nil || bytes.Equal(prev, []byte("[DONE]")) {
					if reason := flush(); reason != "" {
						return nil, o, reason
					}
				}
			}
			pending.Write(data)
			pending.WriteByte('\n')
		}
	}
	if reason := flush(); reason != "" {
		return nil, o, reason
	}
	if result.Len() == 0 {
		return nil, o, "stream"
	}
	return result.Bytes(), o, ""
}

// Gemini generateContent names the model in the URL. The live capture
// supplies the actual upstream model; import may take it from the route.
// Both paths check the channel allowlist. Keep biz_request.json unchanged.
func checkRequest(raw []byte, proto, model string) (common.RawMessage, string) {
	var req struct {
		Model          common.RawMessage `json:"model"`
		ClientMetadata common.RawMessage `json:"client_metadata"`
	}
	body := bytes.TrimSpace(raw)
	if len(body) == 0 || body[0] != '{' || !utf8.Valid(body) || common.Unmarshal(body, &req) != nil {
		return nil, "request"
	}
	if strings.TrimSpace(model) == "" {
		return nil, "model"
	}
	if proto != "VERTEX" || len(req.Model) != 0 {
		var supplied string
		if common.Unmarshal(req.Model, &supplied) != nil || supplied != model {
			return nil, "model"
		}
	}
	return req.ClientMetadata, ""
}

func (c Candidate) Convert() (Record, string) {
	if c.Truncated {
		return Record{}, "truncated"
	}
	if c.CompletedAt <= 0 || c.Status < 100 || c.Status > 599 {
		return Record{}, "status_time"
	}
	proto := protocol(c.Format)
	if proto == "" || !ValidPlatform(c.Platform) {
		return Record{}, "protocol"
	}
	clientMetadata, reason := checkRequest(c.Request, proto, c.Model)
	if reason != "" {
		return Record{}, reason
	}
	if c.SessionID == "" && len(clientMetadata) > 0 {
		var client struct {
			Session string `json:"session_id"`
		}
		if common.Unmarshal(clientMetadata, &client) == nil {
			c.SessionID = client.Session
		}
	}
	request, err := common.CompactJSON(c.Request)
	if err != nil {
		return Record{}, "request"
	}
	response, o, reason := parseResponse(c.Response, c.Stream, proto)
	if reason != "" {
		return Record{}, reason
	}
	if o.id == "" {
		return Record{}, "request_id"
	}
	if !o.hasUsage {
		return Record{}, "usage"
	}
	mode := "SYNC"
	if c.Stream {
		mode = "STREAM"
	}
	return Record{Meta: Metadata{RequestID: o.id, SessionID: c.SessionID,
		RequestTime: time.UnixMilli(c.CompletedAt).In(Beijing).Format(TimeLayout),
		HTTPStatus:  c.Status, Protocol: proto, RequestMode: mode, ModelName: c.Model,
		Platform: c.Platform, InputTokens: o.in, OutputTokens: o.out, ProviderCode: ProviderCode},
		Request: request, Response: response}, ""
}
