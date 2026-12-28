package service

import (
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/tidwall/gjson"
)

// The pool lives only for the selected, admitted rows of one export. Scanning
// builds it on one goroutine; parallel replay only reads it. Exact names keep
// e.g. foo-bar and foo_bar distinct. Store each schema once, not once per row.
type sessionToolPool struct {
	ownerByID map[int]int
	byName    map[toolRef]map[apiToolDefinition]*toolCandidate
}

type toolCandidate struct {
	sessions map[string]bool
	schema   map[string]any
}

func newSessionToolPool() *sessionToolPool {
	return &sessionToolPool{ownerByID: make(map[int]int), byName: make(map[toolRef]map[apiToolDefinition]*toolCandidate)}
}

func (p *sessionToolPool) empty() bool { return p == nil || len(p.byName) == 0 }

// A client-supplied session ID is not a global identity. Keep user IDs only
// in the task's private index, never in the JSONL or the on-disk spool.
func (p *sessionToolPool) recordSession(rowID int, sessionID string) string {
	if p == nil || sessionID == "" {
		return ""
	}
	return strconv.Itoa(p.ownerByID[rowID]) + ":" + sessionID
}

func (p *sessionToolPool) addRecord(log *model.ConversationLog, defs []apiToolDefinition) {
	if p == nil {
		return
	}
	if log.UserId != 0 && log.SessionId != "" {
		p.ownerByID[log.Id] = log.UserId
	}
	p.addTools(p.recordSession(log.Id, log.SessionId), defs)
}

func (p *sessionToolPool) addTools(sessionID string, tools []apiToolDefinition) {
	if p == nil {
		return
	}
	for _, def := range tools {
		if !def.complete() || def.template() {
			continue
		}
		options := p.byName[def.ref()]
		if options == nil {
			options = make(map[apiToolDefinition]*toolCandidate)
			p.byName[def.ref()] = options
		}
		candidate := options[def]
		if candidate == nil {
			candidate = &toolCandidate{sessions: make(map[string]bool)}
			if !def.custom {
				value, err := common.DecodeUniqueJSON([]byte(def.Parameters))
				if err != nil {
					continue
				}
				candidate.schema, _ = asMap(value)
			}
			options[def] = candidate
		}
		if sessionID != "" {
			candidate.sessions[sessionID] = true
		}
	}
}

func (p *sessionToolPool) addRequestBody(_ string, body string) {
	if p != nil {
		p.addTools("", declaredAPITools(body))
	}
}

type toolUse struct {
	custom    bool
	mixed     bool
	arguments []string
}

type calledTools map[toolRef]*toolUse

func (calls calledTools) observe(ref toolRef, arguments string, custom bool) {
	ref.name = strings.TrimSpace(ref.name)
	if ref.name == "" {
		return
	}
	use := calls[ref]
	if use == nil {
		use = &toolUse{custom: custom}
		calls[ref] = use
	}
	if use.custom != custom {
		use.mixed = true
	}
	if !custom {
		use.arguments = append(use.arguments, arguments)
	}
}

func calledSessionTools(messages []SessionMessage) calledTools {
	calls := make(calledTools)
	for _, msg := range messages {
		if msg.Role != "assistant" {
			continue
		}
		for _, c := range msg.ToolCalls {
			calls.observe(toolRef{name: c.Name}, c.Arguments, false)
		}
	}
	return calls
}

// Inspect only structured tool calls, not text or tool results. Take native
// argument objects from the original JSON. Re-encoding a map containing
// float64 here can make two neighbouring large integers select the wrong tool.
func (s *apiToolSet) calledTools(request, response string) calledTools {
	wire := s.wire
	refFor := func(fn gjson.Result) toolRef {
		ref := toolRef{name: fn.Get("name").Str}
		if wire == toolResponses {
			ref.namespace = fn.Get("namespace").Str
			// A deferred top-level tool can identify itself as the namespace.
			// An explicit local group of that name always wins.
			if ref.namespace == ref.name && s.groups[ref.namespace] == nil {
				ref.namespace = ""
			}
		}
		return ref
	}
	calls := make(calledTools)
	each := func(list gjson.Result, visit func(gjson.Result)) {
		if list.IsArray() {
			list.ForEach(func(_, item gjson.Result) bool {
				visit(item)
				return true
			})
		}
	}
	call := func(fn gjson.Result, key string) {
		args := fn.Get(key)
		raw := args.Raw
		if args.Type == gjson.String {
			raw = args.Str
		}
		calls.observe(refFor(fn), raw, false)
	}
	switch wire {
	case toolResponses:
		observe := func(item gjson.Result) {
			switch item.Get("type").Str {
			case "function_call":
				call(item, "arguments")
			case "custom_tool_call":
				calls.observe(refFor(item), "", true)
			}
		}
		each(gjson.Get(request, "input"), observe)
		each(gjson.Get(response, "output"), observe)
	case toolClaude:
		observe := func(item gjson.Result) {
			if item.Get("type").Str == "tool_use" {
				call(item, "input")
			}
		}
		each(gjson.Get(request, "messages"), func(msg gjson.Result) {
			if msg.Get("role").Str == "assistant" {
				each(msg.Get("content"), observe)
			}
		})
		each(gjson.Get(response, "content"), observe)
	case toolGemini:
		observe := func(part gjson.Result) {
			fn := part.Get("functionCall")
			if !fn.Exists() {
				fn = part.Get("function_call")
			}
			if fn.IsObject() {
				call(fn, "args")
			}
		}
		each(gjson.Get(request, "contents"), func(msg gjson.Result) {
			if msg.Get("role").Str == "model" {
				each(msg.Get("parts"), observe)
			}
		})
		each(gjson.Get(response, "candidates"), func(choice gjson.Result) {
			each(choice.Get("content.parts"), observe)
		})
	case toolChat:
		observe := func(msg gjson.Result) {
			each(msg.Get("tool_calls"), func(item gjson.Result) {
				call(item.Get("function"), "arguments")
			})
			if legacy := msg.Get("function_call"); legacy.IsObject() {
				call(legacy, "arguments")
			}
		}
		each(gjson.Get(request, "messages"), func(msg gjson.Result) {
			if msg.Get("role").Str == "assistant" {
				observe(msg)
			}
		})
		each(gjson.Get(response, "choices"), func(choice gjson.Result) {
			observe(choice.Get("message"))
		})
	}
	return calls
}

// ConversationToolFillStats describes the strict API copy after same-exchange
// recovery. Count each qualified name once per row, not once per invocation or
// destination. A record with no source is still exported.
type ConversationToolFillStats struct {
	CheckedRecords   int64   `json:"checked_records"`
	UncheckedRecords int64   `json:"unchecked_records"`
	GapRecords       int64   `json:"gap_records"`
	RemainingRecords int64   `json:"remaining_records"`
	MissingBefore    int64   `json:"missing_before"`
	Filled           int64   `json:"filled"`
	SameSession      int64   `json:"same_session"`
	CrossSession     int64   `json:"cross_session"`
	Remaining        int64   `json:"remaining"`
	Ambiguous        int64   `json:"ambiguous"`
	Incompatible     int64   `json:"incompatible"`
	FillRate         float64 `json:"fill_rate"`
}

func (s *ConversationToolFillStats) add(v ConversationToolFillStats) {
	s.CheckedRecords += v.CheckedRecords
	s.UncheckedRecords += v.UncheckedRecords
	s.GapRecords += v.GapRecords
	s.RemainingRecords += v.RemainingRecords
	s.MissingBefore += v.MissingBefore
	s.Filled += v.Filled
	s.SameSession += v.SameSession
	s.CrossSession += v.CrossSession
	s.Remaining += v.Remaining
	s.Ambiguous += v.Ambiguous
	s.Incompatible += v.Incompatible
	if s.MissingBefore > 0 {
		s.FillRate = float64(s.Filled) / float64(s.MissingBefore)
	}
}

func (s *apiToolSet) covers(ref toolRef, use *toolUse) bool {
	slot := s.byName[ref]
	return !use.mixed && slot.custom == use.custom && slot.complete() && !slot.template()
}

func enrichAPITools(provider, sessionID, body string, response common.RawMessage, pool *sessionToolPool) (string, ConversationToolFillStats) {
	if !gjson.Valid(body) || !gjson.Parse(body).IsObject() {
		return body, ConversationToolFillStats{UncheckedRecords: 1}
	}
	wire := toolWireFor(provider, body)
	tools := readAPITools(body, wire, false)
	if tools == nil {
		return body, ConversationToolFillStats{UncheckedRecords: 1}
	}
	calls := tools.calledTools(body, string(response))
	stats := ConversationToolFillStats{CheckedRecords: 1}
	decisions := make(map[toolRef]toolResolution)
	var selected []apiToolDefinition
	for _, ref := range sortedToolRefs(calls) {
		use := calls[ref]
		if tools.covers(ref, use) {
			continue
		}
		def, status := pool.resolve(sessionID, ref, use, tools.recipient(ref))
		decisions[ref] = status
		if status == toolSameSession || status == toolCrossSession {
			selected = append(selected, def)
		}
	}
	if len(decisions) == 0 {
		return body, stats
	}
	stats.GapRecords = 1
	stats.MissingBefore = int64(len(decisions))
	conflicts := tools.supplyAll(selected)
	result := tools.write(body)
	// Verify the actual serialized, protocol-native declarations. Do not count
	// a lookup hit, template, or tool mentioned only in the system prompt.
	final := readAPITools(result, wire, false)
	if final == nil {
		return body, ConversationToolFillStats{UncheckedRecords: 1}
	}
	for ref, status := range decisions {
		switch status {
		case toolAmbiguous:
			stats.Ambiguous++
		case toolIncompatible:
			stats.Incompatible++
		case toolSameSession, toolCrossSession:
			if conflicts[ref.namespace] {
				stats.Ambiguous++
			} else if final.covers(ref, calls[ref]) {
				stats.Filled++
				if status == toolSameSession {
					stats.SameSession++
				} else {
					stats.CrossSession++
				}
			}
		}
	}
	stats.Remaining = stats.MissingBefore - stats.Filled
	if stats.Remaining > 0 {
		stats.RemainingRecords = 1
	}
	return result, stats
}

func enrichStrictAPIRecord(record *StrictAPIRecord, pool *sessionToolPool, sourceID int) ConversationToolFillStats {
	if !gjson.Valid(record.ResponseBody) || !gjson.Parse(record.ResponseBody).IsObject() {
		return ConversationToolFillStats{UncheckedRecords: 1}
	}
	body, result := enrichAPITools(record.Provider, pool.recordSession(sourceID, record.SessionID), record.RequestBody, common.RawMessage(record.ResponseBody), pool)
	record.RequestBody = body
	return result
}

type toolResolution uint8

const (
	noToolSource toolResolution = iota
	toolSameSession
	toolCrossSession
	toolAmbiguous
	toolIncompatible
)

// Prefer the same session among compatible sources. Require every invocation of
// the tool to fit; if equally good declarations disagree, do not pick by order.
func (p *sessionToolPool) resolve(sessionID string, ref toolRef, use *toolUse, local apiToolSlot) (apiToolDefinition, toolResolution) {
	if p.empty() || len(p.byName[ref]) == 0 {
		return apiToolDefinition{}, noToolSource
	}
	if use.mixed || local.Name != "" && local.custom != use.custom {
		return apiToolDefinition{}, toolIncompatible
	}
	args := make([]map[string]any, 0, len(use.arguments))
	for _, raw := range use.arguments {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		value, err := common.DecodeUniqueJSON([]byte(raw))
		obj, ok := asMap(value)
		if err != nil || !ok {
			return apiToolDefinition{}, toolIncompatible
		}
		args = append(args, obj)
	}
	var best apiToolDefinition
	var found, same, tied bool
	bestScore := 0
	for def, c := range p.byName[ref] {
		if def.custom != use.custom {
			continue
		}
		if local.Parameters != "" && local.Parameters != "{}" && !local.template() && local.Parameters != def.Parameters {
			continue
		}
		score := 0
		fits := true
		for _, obj := range args {
			if !toolSchemaAccepts(c.schema, obj) {
				fits = false
				break
			}
			properties, _ := asMap(c.schema["properties"])
			for key := range obj {
				if _, ok := properties[key]; ok {
					score++
				}
			}
		}
		if !fits {
			continue
		}
		if local.group.name != "" {
			def.group = local.group
		}
		own := c.sessions[sessionID]
		if !found || own && !same || own == same && score > bestScore {
			best, found, same, tied, bestScore = def, true, own, false, score
		} else if own == same && score == bestScore && best != def {
			tied = true
		}
	}
	switch {
	case !found:
		return apiToolDefinition{}, toolIncompatible
	case tied:
		return apiToolDefinition{}, toolAmbiguous
	case same:
		return best, toolSameSession
	default:
		return best, toolCrossSession
	}
}

// A conservative structural check, not a JSON Schema interpreter. Do not fetch
// references, evaluate code, or construct a schema from an observed argument.
func toolSchemaAccepts(schema map[string]any, v any) bool {
	if v == nil && schema["nullable"] == true {
		return true
	}
	if constant, set := schema["const"]; set && !reflect.DeepEqual(constant, v) {
		return false
	}
	if values := asSlice(schema["enum"]); len(values) > 0 && !slices.ContainsFunc(values, func(item any) bool { return reflect.DeepEqual(item, v) }) {
		return false
	}
	typ, _ := schema["type"].(string)
	switch strings.ToLower(typ) {
	case "object":
		if _, ok := asMap(v); !ok {
			return false
		}
	case "array":
		if _, ok := v.([]any); !ok {
			return false
		}
	case "string":
		if _, ok := v.(string); !ok {
			return false
		}
	case "number", "integer":
		n, ok := v.(common.JSONNumber)
		if !ok || strings.EqualFold(typ, "integer") && strings.ContainsAny(n.String(), ".Ee") {
			return false
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return false
		}
	case "null":
		return v == nil
	}
	switch x := v.(type) {
	case map[string]any:
		for _, k := range asSlice(schema["required"]) {
			if name, ok := k.(string); ok {
				if _, present := x[name]; !present {
					return false
				}
			}
		}
		props, _ := asMap(schema["properties"])
		for name, val := range x {
			prop, known := props[name]
			if !known {
				prop = schema["additionalProperties"]
			}
			if prop == false {
				return false
			}
			if sub, ok := asMap(prop); ok && !toolSchemaAccepts(sub, val) {
				return false
			}
		}
	case []any:
		if sub, ok := asMap(schema["items"]); ok {
			for _, item := range x {
				if !toolSchemaAccepts(sub, item) {
					return false
				}
			}
		}
	}
	return true
}
