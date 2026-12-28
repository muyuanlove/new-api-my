package service

import (
	"maps"
	"strings"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
)

// Progress estimates belong to the stream, not to the signed content block or
// cumulative message usage. Keep each block's events in order, including null.
type claudeStreamMetadata struct {
	thinkingEstimates map[int][]any
}

// Keep the upstream block, including opaque fields such as redacted_thinking.data.
// Builders are scoped to one index: signatures must never move between blocks.
type claudeStreamBlock struct {
	value          map[string]any
	fragments      map[string]*strings.Builder
	closed         bool
	signatureParts map[string]bool
	estimates      []any // nil or a validated JSON integer per estimate event
}

func (b *claudeStreamBlock) appendDelta(delta map[string]any) bool {
	kind, typed := delta["type"].(string)
	fields := len(delta)
	if estimate, present := delta["estimated_tokens"]; present {
		text, ok := delta["thinking"].(string)
		if kind != "thinking_delta" || fields != 3 || !ok {
			return false
		}
		if estimate != nil {
			n, ok := estimate.(common.JSONNumber)
			count, err := n.Int64()
			if !ok || err != nil || count < 0 {
				return false
			}
		}
		b.estimates = append(b.estimates, estimate)
		// Redacted blocks can carry estimate-only updates. Never add a
		// plaintext field to the original opaque block.
		if b.value["type"] == "redacted_thinking" {
			return text == ""
		}
		fields--
	}
	// An unfamiliar extension must not disappear during a successful reconstruction.
	if fields != 1 && !(typed && fields == 2) {
		return false
	}
	field := ""
	switch kind {
	case "text_delta":
		field = "text"
	case "thinking_delta":
		field = "thinking"
	case "signature_delta":
		field = "signature"
	case "input_json_delta":
		field = "partial_json"
	case "citations_delta":
		citation, ok := asMap(delta["citation"])
		if !ok {
			return false
		}
		citations, ok := b.value["citations"].([]any)
		if !ok && b.value["citations"] != nil {
			return false
		}
		b.value["citations"] = append(citations, citation)
		return true
	case "":
		// Some compatible gateways omit the discriminator.
		for _, key := range []string{"text", "thinking", "signature", "partial_json"} {
			if _, present := delta[key]; present {
				if field != "" {
					return false
				}
				field = key
			}
		}
	default:
		return false
	}
	if (field == "signature" || field == "thinking") && b.value["type"] != "thinking" {
		return false
	}
	part, ok := delta[field].(string)
	if !ok || field == "" {
		return false
	}
	if field == "signature" {
		// A replay cannot be distinguished reliably from an intended repetition.
		// Quarantine ambiguous input rather than inventing a signature.
		if strings.TrimSpace(part) == "" || b.signatureParts[part] || b.value["signature"] == part {
			return false
		}
		if b.signatureParts == nil {
			b.signatureParts = make(map[string]bool)
		}
		if prev := b.fragments[field]; prev != nil && prev.String() == part {
			return false
		}
		b.signatureParts[part] = true
	}
	if b.fragments == nil {
		b.fragments = make(map[string]*strings.Builder)
	}
	buf := b.fragments[field]
	if buf == nil {
		buf = new(strings.Builder)
		if initial, ok := b.value[field].(string); ok {
			buf.WriteString(initial)
		} else if b.value[field] != nil {
			return false
		}
		b.fragments[field] = buf
	}
	buf.WriteString(part)
	return true
}

func (b *claudeStreamBlock) finish() bool {
	for key, buf := range b.fragments {
		if key != "partial_json" {
			b.value[key] = buf.String()
			continue
		}
		if buf.Len() == 0 {
			continue
		}
		// A tool argument can be split inside a string, escape, or large integer.
		input, err := common.DecodeUniqueJSON([]byte(buf.String()))
		if err != nil {
			return false
		}
		if _, ok := asMap(input); !ok {
			return false
		}
		if prior, ok := asMap(b.value["input"]); ok && len(prior) > 0 {
			// Some gateways supply initial arguments alongside incremental ones.
			incoming, _ := asMap(input)
			for key := range incoming {
				if _, exists := prior[key]; exists {
					return false
				}
			}
			maps.Copy(prior, incoming)
		} else {
			b.value["input"] = input
		}
	}
	if b.value["type"] == "thinking" {
		sig, ok := b.value["signature"].(string)
		return ok && strings.TrimSpace(sig) != ""
	}
	return true
}

func reconstructClaudeStream(chunks []string, meta *claudeStreamMetadata) (string, []string) {
	// Failure keeps the raw response in the log instead of exporting a partial message.
	invalid := []string{"stream_reconstruction_invalid_json"}
	incomplete := []string{"stream_reconstruction_incomplete"}
	var body map[string]any
	blocks := make(map[int]*claudeStreamBlock)
	complete, finalDelta := false, false
	// Older compatible gateways send untyped deltas without block/message stops.
	sawUntyped, sawTyped, sawStop := false, false, false
	for _, payload := range chunks {
		if !utf8.ValidString(payload) {
			return "", invalid
		}
		raw, err := common.DecodeUniqueJSON([]byte(payload))
		event, ok := asMap(raw)
		if err != nil || !ok {
			return "", invalid
		}
		if complete && event["type"] != "ping" {
			return "", incomplete
		}
		switch event["type"] {
		case "ping":
			continue
		case "message_start":
			if body != nil {
				return "", incomplete
			}
			body, ok = asMap(event["message"])
			if !ok {
				return "", invalid
			}
			if initial, exists := body["content"]; exists && initial != nil {
				content, ok := initial.([]any)
				if !ok {
					return "", invalid
				}
				for i, item := range content {
					block, ok := asMap(item)
					if !ok {
						return "", invalid
					}
					blocks[i] = &claudeStreamBlock{value: block}
				}
			}
		case "content_block_start", "content_block_delta", "content_block_stop":
			if body == nil || finalDelta {
				return "", incomplete
			}
			n, ok := event["index"].(common.JSONNumber)
			i, err := n.Int64()
			if !ok || err != nil || i < 0 || int64(int(i)) != i {
				return "", invalid
			}
			index := int(i)
			block := blocks[index]
			if event["type"] == "content_block_start" {
				value, ok := asMap(event["content_block"])
				if !ok || block != nil {
					return "", incomplete
				}
				blocks[index] = &claudeStreamBlock{value: value}
				continue
			}
			if block == nil || block.closed {
				return "", incomplete
			}
			if event["type"] == "content_block_stop" {
				sawStop = true
				block.closed = true
				continue
			}
			delta, ok := asMap(event["delta"])
			if delta["type"] == nil {
				sawUntyped = true
			} else {
				sawTyped = true
			}
			if !ok || !block.appendDelta(delta) {
				return "", incomplete
			}
			continue
		case "message_delta":
			if body == nil {
				return "", incomplete
			}
			if event["delta"] != nil {
				delta, ok := asMap(event["delta"])
				if !ok {
					return "", invalid
				}
				for key, value := range delta {
					switch key {
					case "content", "usage":
						return "", incomplete
					case "id", "role", "model", "type":
						continue
					case "stop_reason":
						if value != nil {
							switch value {
							case "end_turn", "tool_use", "stop_sequence", "pause_turn":
								finalDelta = true
							default:
								return "", incomplete
							}
						}
					}
					body[key] = value
				}
			}
		case "message_stop":
			if body == nil {
				return "", incomplete
			}
			complete = true
		default:
			return "", incomplete
		}
		// Message usage is cumulative, but later events often omit input/cache counters.
		if event["usage"] != nil {
			update, ok := asMap(event["usage"])
			if !ok {
				return "", invalid
			}
			usage, ok := asMap(body["usage"])
			if !ok {
				usage = make(map[string]any)
				body["usage"] = usage
			}
			for key, value := range update {
				before, hasBefore := asMap(usage[key])
				after, hasAfter := asMap(value)
				if hasBefore && hasAfter {
					maps.Copy(before, after)
				} else if value != nil || usage[key] == nil {
					usage[key] = value
				}
			}
		}
		for key, value := range event {
			switch key {
			case "type", "message", "delta", "usage", "id", "model", "role", "content", "stop_reason", "stop_sequence":
			default:
				body[key] = value
			}
		}
	}
	legacy := sawUntyped && !sawTyped && !sawStop && !complete && body["type"] == nil
	if body == nil || !finalDelta || (!complete && !legacy) {
		return "", incomplete
	}
	content := make([]any, len(blocks))
	for i := range content {
		b := blocks[i]
		if b == nil || (!b.closed && (!legacy || (b.value["type"] != "text" && b.value["type"] != "tool_use"))) || !b.finish() {
			return "", incomplete
		}
		if meta != nil && len(b.estimates) > 0 {
			if meta.thinkingEstimates == nil {
				meta.thinkingEstimates = make(map[int][]any)
			}
			meta.thinkingEstimates[i] = b.estimates
		}
		content[i] = b.value
	}
	body["content"] = content
	if _, ok := body["type"]; !ok {
		body["type"] = "message"
	}
	if _, ok := body["role"]; !ok {
		body["role"] = "assistant"
	}
	data, err := common.Marshal(body)
	if err != nil {
		return "", invalid
	}
	return string(data), nil
}
