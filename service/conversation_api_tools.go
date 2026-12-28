package service

import (
	"maps"
	"reflect"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A provider can serve more than one API. The body determines whether a
// function belongs at tools[].name (Responses) or tools[].function.name (Chat).
type apiToolWire uint8

const (
	toolSource apiToolWire = iota // accept declarations in any source layout
	toolChat
	toolResponses
	toolClaude
	toolGemini
)

func toolWireFor(provider, body string) apiToolWire {
	// Detect the shape without decoding numeric arguments into float64.
	fields := gjson.GetMany(body, "input", "messages", "contents")
	input, messages, contents := fields[0], fields[1], fields[2]
	switch {
	case input.Type != gjson.Null && messages.Type == gjson.Null:
		return toolResponses
	case contents.Type != gjson.Null:
		return toolGemini
	case provider == "anthropic":
		return toolClaude
	case provider == "google" && messages.Type == gjson.Null:
		return toolGemini
	default:
		return toolChat
	}
}

// A custom Responses tool consumes free-form input. Its grammar must never
// be replaced by a function schema, even when both tools have the same name.
type apiToolDefinition struct {
	SessionTool
	custom bool
	format string
	strict string // distinguishes absent from explicit false
}

func (d apiToolDefinition) complete() bool {
	if d.custom {
		return d.Name != "" && (d.Description != "" || d.format != "")
	}
	return isCompleteSessionTool(d.SessionTool)
}

func (d apiToolDefinition) template() bool {
	if d.custom || d.Name == "" {
		return false
	}
	standard, ok := standardSessionToolDefinition(d.Name)
	return ok && d.SessionTool == standard
}

type apiToolSlot struct {
	apiToolDefinition
	fields    map[string]any
	schemaKey string
}

type apiToolSet struct {
	wire    apiToolWire
	tools   []any
	byName  map[string]apiToolSlot
	changed bool
}

// Decode only tools with exact JSON numbers. The shared analysis map uses
// float64; marshalling it would also rewrite arguments in signed histories.
func readAPITools(body string, wire apiToolWire, repair bool) *apiToolSet {
	s := &apiToolSet{wire: wire, byName: make(map[string]apiToolSlot)}
	raw := gjson.Get(body, "tools")
	if !raw.Exists() || raw.Type == gjson.Null {
		return s
	}
	value, err := common.DecodeUniqueJSON([]byte(raw.Raw))
	if err != nil {
		return nil
	}
	list, ok := value.([]any)
	if !ok {
		return nil
	}
	s.tools = list
	for _, v := range list {
		t, ok := asMap(v)
		if !ok {
			continue
		}
		if wire == toolGemini || wire == toolSource {
			for _, decl := range extractGeminiToolDeclsFromTool(t) {
				if fields, ok := asMap(decl); ok {
					key := "parameters"
					for _, k := range []string{"parametersJsonSchema", "parameters_json_schema"} {
						if fields[k] != nil {
							key = k
							break
						}
					}
					s.addSlot(fields, key, false)
				}
			}
			if wire == toolGemini {
				continue
			}
		}
		typ, _ := t["type"].(string)
		if typ == "custom" && t["input_schema"] == nil && (wire == toolSource || wire == toolResponses) {
			s.addSlot(t, "", true)
			continue
		}
		if typ != "" && typ != "function" && !(typ == "custom" && t["input_schema"] != nil) {
			// Hosted tools are not local functions.
			continue
		}
		if fn, nested := asMap(t["function"]); nested {
			// A gateway may provide both forms. Diverging values are not a
			// reliable declaration in either form, including as a donor.
			for k, v := range fn {
				if prev, exists := t[k]; exists && !reflect.DeepEqual(prev, v) {
					return nil
				}
			}
		}
		if repair && (wire == toolChat || wire == toolResponses) {
			s.normalizeFunction(t)
			typ, _ = t["type"].(string)
		}
		switch wire {
		case toolChat:
			if fn, ok := asMap(t["function"]); ok && typ == "function" {
				s.addSlot(fn, "parameters", false)
			}
		case toolResponses:
			if typ == "function" {
				s.addSlot(t, "parameters", false)
			}
		case toolClaude:
			s.addSlot(t, "input_schema", false)
		case toolSource:
			if fn, ok := asMap(t["function"]); ok && fn["name"] != nil && t["name"] == nil {
				s.addSlot(fn, "parameters", false)
			} else if t["input_schema"] != nil {
				s.addSlot(t, "input_schema", false)
			} else {
				s.addSlot(t, "parameters", false)
			}
		}
	}
	return s
}

// Promote old Chat-shaped entries in Responses, or wrap flat Chat entries.
// Never resolve contradictory fields by dropping one of the source values.
func (s *apiToolSet) normalizeFunction(t map[string]any) {
	fn, nested := asMap(t["function"])
	if t["function"] != nil && !nested {
		return
	}
	if t["name"] == nil && fn["name"] == nil {
		return
	}
	if t["input_schema"] != nil {
		return
	}
	if t["type"] == nil {
		t["type"] = "function"
		s.changed = true
	}
	if s.wire == toolResponses {
		if nested {
			maps.Copy(t, fn)
			delete(t, "function")
			s.changed = true
		}
		return
	}
	if t["name"] == nil {
		return
	}
	if !nested {
		fn = map[string]any{}
		t["function"] = fn
	}
	for _, k := range []string{"name", "description", "parameters", "strict"} {
		if v, ok := t[k]; ok {
			fn[k] = v
			delete(t, k)
			s.changed = true
		}
	}
}

func (s *apiToolSet) addSlot(fields map[string]any, key string, custom bool) {
	name, _ := fields["name"].(string)
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	if _, duplicate := s.byName[name]; duplicate {
		// Editing or lending one of two identically named entries is unsafe.
		s.byName[name] = apiToolSlot{}
		return
	}
	description, _ := fields["description"].(string)
	def := apiToolDefinition{SessionTool: SessionTool{Name: name, Description: description}, custom: custom}
	if custom {
		if format, ok := asMap(fields["format"]); ok {
			def.format = mustJSONString(format)
		}
	} else {
		if params, ok := asMap(fields[key]); ok {
			def.Parameters = mustJSONString(params)
		}
		if strict, ok := fields["strict"].(bool); ok {
			def.strict = asString(strict)
		}
	}
	s.byName[name] = apiToolSlot{apiToolDefinition: def, fields: fields, schemaKey: key}
}

func extractGeminiToolDeclsFromTool(tool map[string]any) []any {
	return asSlice(firstNonNil(tool["functionDeclarations"], tool["function_declarations"]))
}

func declaredAPITools(body string) []apiToolDefinition {
	set := readAPITools(body, toolSource, false)
	if set == nil {
		return nil
	}
	out := make([]apiToolDefinition, 0, len(set.byName))
	for _, entry := range set.byName {
		if entry.complete() && !entry.template() {
			out = append(out, entry.apiToolDefinition)
		}
	}
	return out
}

// Only patch missing fields. Original descriptions, schemas, strict flags
// and provider-specific extensions win over any borrowed definition.
func (s *apiToolSet) supply(d apiToolDefinition) {
	if !d.complete() || (d.custom && s.wire != toolResponses) {
		return
	}
	slot, exists := s.byName[d.Name]
	if exists && (slot.fields == nil || slot.custom != d.custom || slot.complete() && !slot.template()) {
		return
	}
	var params any
	if !d.custom {
		var err error
		params, err = common.DecodeUniqueJSON([]byte(d.Parameters))
		if err != nil {
			return
		}
	}
	if !exists {
		slot = apiToolSlot{fields: map[string]any{"name": d.Name}, schemaKey: "parameters"}
		switch s.wire {
		case toolChat:
			s.tools = append(s.tools, map[string]any{"type": "function", "function": slot.fields})
		case toolResponses:
			slot.fields["type"] = "function"
			if d.custom {
				slot.fields["type"] = "custom"
			}
			s.tools = append(s.tools, slot.fields)
		case toolClaude:
			slot.schemaKey = "input_schema"
			s.tools = append(s.tools, slot.fields)
		case toolGemini:
			s.tools = append(s.tools, map[string]any{"functionDeclarations": []any{slot.fields}})
		default:
			return
		}
		s.changed = true
	}
	fields := slot.fields
	replace := slot.template() && !d.template()
	if d.Description != "" && (replace || strings.TrimSpace(slot.Description) == "") {
		fields["description"] = d.Description
		s.changed = true
	}
	if d.custom {
		if fields["format"] == nil && d.format != "" {
			if format, err := common.DecodeUniqueJSON([]byte(d.format)); err == nil {
				fields["format"] = format
				s.changed = true
			}
		}
	} else if replace || fields[slot.schemaKey] == nil || slot.Parameters == "{}" {
		fields[slot.schemaKey] = params
		s.changed = true
	}
	if d.strict != "" && fields["strict"] == nil && (s.wire == toolResponses || s.wire == toolChat) {
		fields["strict"] = d.strict == "true"
		s.changed = true
	}
}

func (s *apiToolSet) write(body string) string {
	if !s.changed {
		return body
	}
	raw, err := common.Marshal(s.tools)
	if err != nil {
		return body
	}
	patched, err := sjson.SetRaw(body, "tools", string(raw))
	if err != nil {
		return body
	}
	return patched
}
