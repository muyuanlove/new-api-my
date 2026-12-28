package service

import (
	"maps"
	"reflect"
	"slices"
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

// OpenAI Responses identifies a member by both its namespace and name.
// Use a typed key, not punctuation that could also be part of a tool name.
type toolRef struct {
	namespace string
	name      string
}

func sortedToolRefs[V any](byRef map[toolRef]V) []toolRef {
	return slices.SortedFunc(maps.Keys(byRef), func(a, b toolRef) int {
		if a.namespace != b.namespace {
			return strings.Compare(a.namespace, b.namespace)
		}
		return strings.Compare(a.name, b.name)
	})
}

type toolGroup struct {
	name        string
	description string
}

// A custom Responses tool consumes free-form input. Its grammar must never
// be replaced by a function schema, even when both tools have the same name.
type apiToolDefinition struct {
	SessionTool
	group           toolGroup
	custom          bool
	format          string
	strict          string // distinguishes absent from explicit false
	responseOptions string // native Responses options, including explicit false
}

func (d apiToolDefinition) ref() toolRef {
	return toolRef{namespace: d.group.name, name: d.Name}
}

func (d apiToolDefinition) complete() bool {
	if d.custom {
		return d.Name != "" && (d.Description != "" || d.format != "")
	}
	return isCompleteSessionTool(d.SessionTool)
}

func (d apiToolDefinition) template() bool {
	if d.custom || d.Name == "" || d.group.name != "" {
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
	byName  map[toolRef]apiToolSlot
	groups  map[string]map[string]any
	changed bool
}

// Decode only tools with exact JSON numbers. The shared analysis map uses
// float64; marshalling it would also rewrite arguments in signed histories.
func readAPITools(body string, wire apiToolWire, repair bool) *apiToolSet {
	s := &apiToolSet{wire: wire, byName: make(map[toolRef]apiToolSlot), groups: make(map[string]map[string]any)}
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
		if typ == "namespace" && (wire == toolSource || wire == toolResponses) {
			if !s.readNamespace(t, repair) {
				return nil
			}
			continue
		}
		if typ == "custom" && t["input_schema"] == nil && (wire == toolSource || wire == toolResponses) {
			s.addSlot(t, "", true)
			continue
		}
		if typ != "" && typ != "function" && !(typ == "custom" && t["input_schema"] != nil) {
			// Hosted tools are not local functions.
			continue
		}
		if conflictingToolFields(t) {
			return nil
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

// Read only the function/custom members, never the container itself. The
// recipient keeps its own namespace metadata; a new group is populated with
// the requested members, not the donor's other tools.
func (s *apiToolSet) readNamespace(t map[string]any, repair bool) bool {
	name, _ := t["name"].(string)
	description, described := t["description"].(string)
	members, valid := t["tools"].([]any)
	if strings.TrimSpace(name) == "" || !valid || !described || s.groups[name] != nil {
		return false
	}
	s.groups[name] = t
	group := toolGroup{name: name, description: description}
	for _, v := range members {
		child, ok := asMap(v)
		if !ok {
			continue
		}
		switch child["type"] {
		case "function":
			if conflictingToolFields(child) {
				return false
			}
			if repair {
				s.normalizeFunction(child)
			}
			if fn, ok := asMap(child["function"]); ok && s.wire == toolSource && child["name"] == nil {
				child = fn
			}
			s.indexSlot(child, "parameters", false, group)
		case "custom":
			s.indexSlot(child, "", true, group)
		}
	}
	return true
}

// A gateway may provide both forms. Diverging values are not a reliable
// declaration in either form, including as a donor.
func conflictingToolFields(t map[string]any) bool {
	fn, _ := asMap(t["function"])
	for k, v := range fn {
		if prev, exists := t[k]; exists && !reflect.DeepEqual(prev, v) {
			return true
		}
	}
	return false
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
	s.indexSlot(fields, key, custom, toolGroup{})
}

func (s *apiToolSet) indexSlot(fields map[string]any, key string, custom bool, group toolGroup) {
	name, _ := fields["name"].(string)
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	ref := toolRef{namespace: group.name, name: name}
	if _, duplicate := s.byName[ref]; duplicate {
		// Editing or lending one of two identically named entries is unsafe.
		s.byName[ref] = apiToolSlot{}
		return
	}
	description, _ := fields["description"].(string)
	def := apiToolDefinition{SessionTool: SessionTool{Name: name, Description: description}, group: group, custom: custom}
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
	// Keep only native declaration options. Do not copy arbitrary metadata
	// from a different conversation or translate these fields to Chat.
	if custom || key == "parameters" && fields["type"] == "function" {
		opts := make(map[string]any)
		for _, k := range []string{"async", "defer_loading"} {
			if v, ok := fields[k].(bool); ok {
				opts[k] = v
			}
		}
		if allowed, ok := fields["allowed_callers"].([]any); ok {
			opts["allowed_callers"] = allowed
		}
		if schema, ok := asMap(fields["output_schema"]); ok && !custom {
			opts["output_schema"] = schema
		}
		if len(opts) != 0 {
			def.responseOptions = mustJSONString(opts)
		}
	}
	s.byName[ref] = apiToolSlot{apiToolDefinition: def, fields: fields, schemaKey: key}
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

// A recipient can already own the group but be missing one of its members.
// In that case the donor's parent description will not be used in the patch.
func (s *apiToolSet) recipient(ref toolRef) apiToolSlot {
	slot := s.byName[ref]
	if group := s.groups[ref.namespace]; group != nil {
		desc, _ := group["description"].(string)
		slot.group = toolGroup{name: ref.namespace, description: desc}
	}
	return slot
}

// Decide which new groups are safe before making any changes. Two disjoint
// member names alone are not evidence that incompatible parents can be joined.
func (s *apiToolSet) supplyAll(defs []apiToolDefinition) map[string]bool {
	parents := make(map[string]string)
	conflicts := make(map[string]bool)
	for _, d := range defs {
		key := d.group.name
		if key == "" || s.groups[key] != nil {
			continue
		}
		if desc, known := parents[key]; known && desc != d.group.description {
			conflicts[key] = true
		}
		parents[key] = d.group.description
	}
	for _, d := range defs {
		if !conflicts[d.group.name] {
			s.supply(d)
		}
	}
	return conflicts
}

// Only patch missing fields. Original descriptions, schemas, strict flags
// and provider-specific extensions win over any borrowed definition.
func (s *apiToolSet) supply(d apiToolDefinition) {
	if !d.complete() || ((d.custom || d.group.name != "") && s.wire != toolResponses) {
		return
	}
	slot, exists := s.byName[d.ref()]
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
			if d.group.name == "" {
				s.tools = append(s.tools, slot.fields)
			} else {
				group := s.groups[d.group.name]
				if group == nil {
					group = map[string]any{"type": "namespace", "name": d.group.name, "description": d.group.description}
					s.groups[d.group.name] = group
					s.tools = append(s.tools, group)
				}
				group["tools"] = append(asSlice(group["tools"]), slot.fields)
			}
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
	if s.wire == toolResponses && d.responseOptions != "" {
		options, err := common.DecodeUniqueJSON([]byte(d.responseOptions))
		if opts, ok := asMap(options); err == nil && ok {
			for k, value := range opts {
				if _, existing := fields[k]; !existing {
					fields[k] = value
					s.changed = true
				}
			}
		}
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
