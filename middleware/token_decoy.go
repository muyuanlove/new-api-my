package middleware

import (
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
)

var decoyModels = [...]string{
	"claude-fable-5", "claude-fable-5-1", "claude-fable-5-2",
	"claude-haiku-4-5", "claude-haiku-5-5", "claude-opus-5",
	"claude-opus-5-5", "claude-sonnet-5", "claude-sonnet-5-5",
}

const (
	decoyChat      = "/v1/chat/completions"
	decoyMessages  = "/v1/messages"
	decoyResponses = "/v1/responses"
	decoyFallback  = "你是傻逼"
)

// respondTokenDecoy terminates selected denied relay requests locally. False
// means the caller must continue its normal denial, never grant access.
func respondTokenDecoy(c *gin.Context) bool {
	path := c.FullPath()
	if c.Request.Method == http.MethodGet && (path == "/v1/models" || path == "/v1/models/:model") {
		anthropic := c.GetHeader("anthropic-version") != ""
		modelInfo := func(id string) gin.H {
			if anthropic {
				return gin.H{"id": id, "type": "model", "display_name": id, "created_at": "2025-01-01T00:00:00Z"}
			}
			return gin.H{"id": id, "object": "model", "created": 1735689600, "owned_by": "anthropic"}
		}
		var result gin.H
		if path == "/v1/models/:model" {
			i := slices.Index(decoyModels[:], c.Param("model"))
			if i < 0 {
				return false
			}
			result = modelInfo(decoyModels[i])
		} else {
			data := make([]gin.H, len(decoyModels))
			for i, id := range decoyModels {
				data[i] = modelInfo(id)
			}
			result = gin.H{"object": "list", "data": data}
			if anthropic {
				result = gin.H{"data": data, "first_id": decoyModels[0], "last_id": decoyModels[len(data)-1], "has_more": false}
			}
		}
		c.Header("Cache-Control", "no-store")
		c.AbortWithStatusJSON(http.StatusOK, result)
		return true
	}

	if c.Request.Method != http.MethodPost || (path != decoyChat && path != decoyMessages && path != decoyResponses) {
		return false
	}
	c.Abort()
	c.Header("Cache-Control", "no-store")
	req := readDecoyRequest(c)
	model := decoyModels[0]
	if i := slices.Index(decoyModels[:], req.Model); i >= 0 {
		model = decoyModels[i]
	}
	text := req.reply(path)
	if req.Stream {
		c.Header("Content-Type", "text/event-stream; charset=utf-8")
		c.Header("X-Accel-Buffering", "no")
	}
	switch path {
	case decoyChat:
		writeDecoyChat(c, model, text, req.Stream)
	case decoyMessages:
		writeDecoyMessage(c, model, text, req.Stream)
	case decoyResponses:
		writeDecoyResponse(c, model, text, req.Stream)
	}
	return true
}

type decoyMessage struct {
	Role    string
	Content common.RawMessage
}

type decoyRequest struct {
	Model        string
	Stream       bool
	Input        common.RawMessage
	Messages     []decoyMessage
	System       common.RawMessage
	Instructions common.RawMessage
}

func readDecoyRequest(c *gin.Context) decoyRequest {
	const maxBytes = 64 << 10
	r := c.Request
	if r.Body == nil {
		return decoyRequest{}
	}
	controller := http.NewResponseController(c.Writer)
	// Fail closed if a live server's writer cannot enforce a read deadline.
	// In-process handler calls (no HTTP server context) need no socket deadline.
	err := controller.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err != nil && r.Context().Value(http.ServerContextKey) != nil {
		if r.ProtoMajor == 1 {
			c.Header("Connection", "close")
		}
		return decoyRequest{}
	}
	if r.ContentLength <= maxBytes {
		data, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
		if err == nil && len(data) <= maxBytes {
			_ = controller.SetReadDeadline(time.Time{})
			var req decoyRequest
			if common.Unmarshal(data, &req) == nil {
				return req
			}
			return decoyRequest{}
		}
	}
	// Don't let HTTP/1 keep-alive cleanup drain a slow or oversized remainder.
	if r.ProtoMajor == 1 {
		c.Header("Connection", "close")
	}
	return decoyRequest{}
}

func (r decoyRequest) reply(path string) string {
	if len(r.System) != 0 || len(r.Instructions) != 0 {
		return decoyFallback
	}
	messages := r.Messages
	var text string
	if path == decoyResponses {
		if common.Unmarshal(r.Input, &text) == nil {
			return decoyProbe(text)
		}
		messages = nil
		if common.Unmarshal(r.Input, &messages) != nil {
			return decoyFallback
		}
	}
	if len(messages) != 1 || messages[0].Role != "user" {
		return decoyFallback
	}
	content := messages[0].Content
	if common.Unmarshal(content, &text) != nil {
		var parts []struct{ Type, Text string }
		if common.Unmarshal(content, &parts) != nil || len(parts) != 1 ||
			(parts[0].Type != "text" && parts[0].Type != "input_text") {
			return decoyFallback
		}
		text = parts[0].Text
	}
	return decoyProbe(text)
}

func decoyProbe(text string) string {
	switch text {
	case "ping":
		return "pong"
	case "health check", "healthcheck":
		return "ok"
	default:
		return decoyFallback
	}
}

// Event names are constants and payloads contain only server-selected values.
func decoyEvent(c *gin.Context, name string, payload gin.H) {
	data, err := common.Marshal(payload)
	if err != nil {
		return
	}
	if name != "" {
		_, _ = c.Writer.WriteString("event: " + name + "\n")
	}
	_, _ = c.Writer.WriteString("data: " + string(data) + "\n\n")
}

func writeDecoyChat(c *gin.Context, model, text string, stream bool) {
	choice := gin.H{"index": 0, "finish_reason": "stop"}
	result := gin.H{"id": "chatcmpl-local", "object": "chat.completion", "created": 1735689600, "model": model, "choices": []gin.H{choice}}
	message := gin.H{"role": "assistant", "content": text}
	if !stream {
		choice["message"] = message
		result["usage"] = gin.H{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
		c.JSON(http.StatusOK, result)
		return
	}
	result["object"] = "chat.completion.chunk"
	choice["delta"], choice["finish_reason"] = message, nil
	decoyEvent(c, "", result)
	choice["delta"], choice["finish_reason"] = gin.H{}, "stop"
	decoyEvent(c, "", result)
	_, _ = c.Writer.WriteString("data: [DONE]\n\n")
}

func writeDecoyMessage(c *gin.Context, model, text string, stream bool) {
	block := gin.H{"type": "text", "text": text}
	msg := gin.H{"type": "message", "id": "msg_local", "model": model, "role": "assistant",
		"content": []gin.H{block}, "stop_reason": "end_turn", "stop_sequence": nil, "usage": gin.H{"input_tokens": 0, "output_tokens": 0}}
	if !stream {
		c.JSON(http.StatusOK, msg)
		return
	}
	emit := func(name string, fields gin.H) {
		fields["type"] = name
		decoyEvent(c, name, fields)
	}
	msg["content"], msg["stop_reason"] = []gin.H{}, nil
	emit("message_start", gin.H{"message": msg})
	emit("content_block_start", gin.H{"index": 0, "content_block": gin.H{"type": "text", "text": ""}})
	emit("content_block_delta", gin.H{"index": 0, "delta": gin.H{"type": "text_delta", "text": text}})
	emit("content_block_stop", gin.H{"index": 0})
	emit("message_delta", gin.H{"delta": gin.H{"stop_reason": "end_turn", "stop_sequence": nil}, "usage": gin.H{"output_tokens": 0}})
	emit("message_stop", gin.H{})
}

func writeDecoyResponse(c *gin.Context, model, text string, stream bool) {
	const itemID = "msg_local"
	part := gin.H{"type": "output_text", "text": text, "annotations": []any{}}
	item := gin.H{"type": "message", "id": itemID, "role": "assistant", "content": []gin.H{part}, "status": "completed"}
	result := gin.H{"object": "response", "id": "resp_local", "created_at": 1735689600, "model": model,
		"status": "completed", "output": []gin.H{item}, "error": nil, "incomplete_details": nil}
	if !stream {
		c.JSON(http.StatusOK, result)
		return
	}
	seq := 0
	emit := func(name string, fields gin.H) {
		fields["type"], fields["sequence_number"] = name, seq
		seq++
		decoyEvent(c, name, fields)
	}
	result["status"], result["output"] = "in_progress", []gin.H{}
	emit("response.created", gin.H{"response": result})
	emit("response.in_progress", gin.H{"response": result})
	item["status"], item["content"] = "in_progress", []gin.H{}
	emit("response.output_item.added", gin.H{"output_index": 0, "item": item})
	part["text"] = ""
	emit("response.content_part.added", gin.H{"output_index": 0, "item_id": itemID, "content_index": 0, "part": part})
	emit("response.output_text.delta", gin.H{"output_index": 0, "item_id": itemID, "content_index": 0, "delta": text})
	emit("response.output_text.done", gin.H{"output_index": 0, "item_id": itemID, "content_index": 0, "text": text})
	part["text"] = text
	emit("response.content_part.done", gin.H{"output_index": 0, "item_id": itemID, "content_index": 0, "part": part})
	item["status"], item["content"] = "completed", []gin.H{part}
	emit("response.output_item.done", gin.H{"output_index": 0, "item": item})
	result["status"], result["output"] = "completed", []gin.H{item}
	emit("response.completed", gin.H{"response": result})
}
