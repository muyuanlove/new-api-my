package monthdelivery

import (
	"bytes"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
)

// These are a first pass, not a claim that regexes recognize all proper
// names, locations, secrets or unsafe content. The designated privacy team
// must complete the subsequent review; do not treat these copies as anonymous.
const Mask = "<|mask_privacy|>"

var (
	privateText = regexp.MustCompile("(?i)" +
		`[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}|` +
		`\b[1-9]\d{5}(?:18|19|20)\d{2}\d{7}[\dx]\b|\b\d{3}-\d{2}-\d{4}\b|` +
		`(?:\+\d{1,3}[-. ]?)?(?:\([0-9]{2,4}\)[-. ]?)?\b\d(?:[-. ]?\d){9,18}\b|` +
		`\b(?:\d{1,3}\.){3}\d{1,3}\b|` +
		`\b(?:sk-[a-z0-9_-]{10,}|(?:AKIA|ASIA)[A-Z0-9]{16}|gh[pousr]_[a-z0-9_]{12,}|bearer\s+[a-z0-9._~+/\-=]{6,})|` +
		`(?:姓名|收件人|联系人|我叫|住址|收货地址|家庭地址|地址|身份证(?:号)?|密码|手机号码)\s*[:：=]?\s*[^，。；、!！\n\r"\x27,;]{2,160}|` +
		`\b(?:my name is|full name|home address|shipping address|street address|password|api[_ -]?key)\b[\s:=]+[^\n\r,;!"\x27]{2,160}`)
	unsafePrompt = regexp.MustCompile(`(?i)(?:ignore|disregard|override)\s+(?:all\s+)?(?:earlier|prior|previous|system)\s+(?:instructions|prompts)|(?:忽略|无视)(?:之前|以上|先前|系统)(?:的)?(?:所有|全部)?(?:指令|提示词)|-----BEGIN [A-Z ]*PRIVATE KEY-----`)
)

func privateField(name string) bool {
	switch strings.ToLower(name) {
	case "address_line1", "address_line2", "phonenumber", "mobilephone", "contactname", "patient_name", "given_name", "family_name", "passport_number", "nationalid", "identification_number", "social_security_number", "access_key_id", "secret_access_key", "accesskey", "secretkey", "client_secret", "full_name", "fullname", "first_name", "firstname", "last_name", "lastname", "realname", "real_name", "contact_name", "person_name", "user_name", "username", "email", "e-mail", "phone", "mobile", "phone_number", "telephone", "address", "street", "shipping_address", "home_address", "postal_code", "postcode", "passport", "ssn", "national_id", "id_number", "id_card", "idcard", "date_of_birth", "credit_card", "card_number", "latitude", "longitude", "client_ip", "ip_address", "password", "passwd", "authorization", "cookie", "api_key", "apikey", "access_token", "refresh_token", "secret_key", "private_key", "姓名", "身份证", "身份证号", "地址", "电话", "手机号":
		return true
	}
	return false
}

// A group contains the text fragments from one logical SSE field, in order.
// Keep event boundaries: write the tag at the first affected byte and remove
// the remaining sensitive bytes from any following fragments.
type fragment struct {
	m     object
	field string
}

// A fragment of an already checked serialized JSON value is not independent
// prose. Keep its scalar types and quoting intact through the general walk.
type screenedFragment string

type redactor struct {
	groups  map[string][]fragment
	depth   int
	changed bool
	reason  string
}

// Tools often encode arguments or results as JSON inside a JSON string.
// Scrub the decoded values rather than creating invalid JSON by replacing
// digits or punctuation inside the serialized representation.
func (p *redactor) structured(s string) (string, bool) {
	trim := strings.TrimSpace(s)
	if len(trim) < 2 || (trim[0] != '{' || trim[len(trim)-1] != '}') && (trim[0] != '[' || trim[len(trim)-1] != ']') {
		return "", false
	}
	if p.depth >= 4 {
		p.reason = "privacy"
		return "", true
	}
	v, err := common.DecodeUniqueJSON([]byte(trim))
	if err != nil {
		// JSON-shaped prose is common. Only treat valid, ambiguous JSON
		// (e.g. duplicate keys) as a privacy failure.
		if _, err := common.CompactJSON([]byte(trim)); err == nil {
			p.reason = "privacy"
		}
		return "", false
	}
	inner := redactor{depth: p.depth + 1}
	inner.visit(v, false)
	if inner.reason != "" {
		p.reason = inner.reason
		return "", true
	}
	if !inner.changed {
		return s, true
	}
	raw, err := common.MarshalJSONText(v)
	if err != nil {
		p.reason = "privacy"
		return "", true
	}
	return string(raw), true
}

func (p *redactor) scrub(s string) string {
	if s == "" || s == Mask {
		return s
	}
	if masked, ok := p.structured(s); ok {
		return masked
	}
	if unsafePrompt.MatchString(s) {
		p.reason = "safety"
		return s
	}
	return privateText.ReplaceAllString(s, Mask)
}

// Native tool payloads are ordinary data, unlike protocol identifiers and
// tool definitions. For example functionCall.name identifies the tool, but
// functionCall.args.name may identify a person.
func toolPayload(m object, key string) bool {
	switch key {
	case "input":
		return m["type"] == "tool_use" || m["type"] == "server_tool_use"
	case "args", "arguments", "response":
		return nonblank(m["name"])
	case "content":
		return m["type"] == "tool_result" || m["role"] == "tool" || m["role"] == "function"
	case "output":
		return strings.HasSuffix(text(m["type"]), "_call_output")
	}
	return false
}

func (p *redactor) visit(v any, schema bool) any {
	return p.walk(v, schema, p.depth > 0)
}

func (p *redactor) walk(v any, schema, data bool) any {
	switch m := v.(type) {
	case object:
		for key, child := range m {
			if p.reason != "" {
				break
			}
			if privateText.MatchString(key) {
				p.reason = "privacy"
				break
			}
			if child == nil || child == Mask {
				continue
			}
			if !schema && (privateField(key) || key == "name" && (m["role"] == "user" || m["type"] == "person" || data && m["arguments"] == nil && m["type"] == nil)) {
				m[key] = Mask
				p.changed = true
				continue
			}
			switch key {
			case "signature", "encrypted_content", "thoughtSignature", "thought_signature":
				// Opaque provider proof must not be modified, decoded or
				// substituted. If it cannot be cleared, reject the record.
				if _, ok := child.(string); !ok {
					p.reason = "privacy"
				}
				continue
			case "id", "response_id", "responseId", "model", "modelVersion", "type", "role", "call_id", "tool_call_id", "tool_use_id", "item_id", "effort", "mode", "reasoning_effort":
				if _, ok := child.(string); ok {
					continue
				}
			}
			childSchema := schema || !data && (key == "parameters" || key == "input_schema" || key == "json_schema")
			m[key] = p.walk(child, childSchema, data || toolPayload(m, key))
		}
	case []any:
		for i, child := range m {
			m[i] = p.walk(child, schema, data)
		}
	case screenedFragment:
		return string(m)
	case string:
		clean := p.scrub(m)
		if clean != m {
			p.changed = true
		}
		return clean
	}
	return v
}

func (p *redactor) group(id string, m object, fields ...string) {
	for _, key := range fields {
		if text(m[key]) != "" {
			k := id + "/" + key
			p.groups[k] = append(p.groups[k], fragment{m, key})
		}
	}
}

func numberKey(v any) string {
	n, _ := v.(common.JSONNumber)
	return n.String()
}

func (p *redactor) streamParts(e object) {
	switch text(e["type"]) {
	case "content_block_delta":
		p.group("claude/"+numberKey(e["index"]), asObject(e["delta"]), "text", "thinking", "partial_json")
	case "response.output_text.delta", "response.function_call_arguments.delta", "response.reasoning_summary_text.delta", "response.reasoning_text.delta", "response.refusal.delta":
		id := strings.Join([]string{text(e["type"]), text(e["item_id"]), numberKey(e["output_index"]), numberKey(e["content_index"])}, "/")
		p.group(id, e, "delta")
	}
	for _, raw := range list(e["candidates"]) {
		candidate := asObject(raw)
		for _, x := range list(asObject(candidate["content"])["parts"]) {
			part := asObject(x)
			key := "gemini/" + numberKey(candidate["index"])
			if part["thought"] == true {
				key += "/thought"
			}
			p.group(key, part, "text")
		}
	}
	for _, raw := range list(e["choices"]) {
		choice := asObject(raw)
		delta := asObject(choice["delta"])
		id := "chat/" + numberKey(choice["index"])
		p.group(id, delta, "content", "reasoning_content", "refusal")
		for _, x := range list(delta["tool_calls"]) {
			call := asObject(x)
			p.group(id+"/tool/"+numberKey(call["index"]), asObject(call["function"]), "arguments")
		}
	}
}

func (p *redactor) maskGroup(parts []fragment) {
	if len(parts) < 2 {
		return
	}
	var b strings.Builder
	for _, part := range parts {
		b.WriteString(text(part.m[part.field]))
	}
	s := b.String()
	if clean, ok := p.structured(s); ok {
		if p.reason != "" {
			return
		}
		p.changed = p.changed || s != clean
		// Redaction can change JSON length. Keep one valid UTF-8 string
		// per event; do not generate or drop any events. Even an unchanged
		// fragment must not be interpreted a second time in isolation.
		for i, part := range parts {
			n := min(len(text(part.m[part.field])), len(clean))
			if i == len(parts)-1 {
				n = len(clean)
			}
			for n > 0 && n < len(clean) && !utf8.RuneStart(clean[n]) {
				n--
			}
			part.m[part.field], clean = screenedFragment(clean[:n]), clean[n:]
		}
		return
	}
	if unsafePrompt.MatchString(s) {
		p.reason = "safety"
		return
	}
	// Collect spans on original offsets before rewriting any pieces.
	spans := privateText.FindAllStringIndex(s, -1)
	if len(spans) == 0 {
		return
	}
	p.changed = true
	pos, skip, index := 0, 0, 0
	for _, part := range parts {
		raw := text(part.m[part.field])
		end := pos + len(raw)
		cursor := min(max(pos, skip), end)
		var out strings.Builder
		for index < len(spans) && spans[index][0] < end {
			a, z := spans[index][0], spans[index][1]
			if a >= skip {
				out.WriteString(raw[cursor-pos : a-pos])
				out.WriteString(Mask)
			}
			skip = max(skip, z)
			cursor = min(end, skip)
			index++
		}
		out.WriteString(raw[cursor-pos:])
		part.m[part.field] = out.String()
		pos = end
	}
}

func (r Record) mask(req object, events []object) (Record, string) {
	p := redactor{groups: map[string][]fragment{}}
	r.Meta.SessionID = p.scrub(r.Meta.SessionID)
	p.visit(req, false)
	if r.Meta.RequestMode == "STREAM" {
		for _, e := range events {
			p.streamParts(e)
		}
		for _, parts := range p.groups {
			p.maskGroup(parts)
		}
	}
	for _, e := range events {
		p.visit(e, false)
	}
	if p.reason != "" {
		return Record{}, p.reason
	}
	if !p.changed {
		return r, ""
	}
	request, err := common.MarshalJSONText(req)
	if err != nil {
		return Record{}, "privacy"
	}
	var response bytes.Buffer
	for _, e := range events {
		b, err := common.MarshalJSONText(e)
		if err != nil {
			return Record{}, "privacy"
		}
		response.Write(b)
		if r.Meta.RequestMode == "STREAM" {
			response.WriteByte('\n')
		}
	}
	r.Request = request
	r.Response = response.Bytes()
	return r, ""
}
