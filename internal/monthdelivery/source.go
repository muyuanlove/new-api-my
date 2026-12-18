package monthdelivery

import (
	"bufio"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
)

// ReadSource accepts only an operator-specified, private JSONL file in the
// supplier's raw input format. It never scans the New API log database or the
// S3 export directory. The caller must not retain slices of the scanner buffer.
func (c Config) ReadSource(channel int, filename string, visit func(Record) error) error {
	p, ok := c.Channels[channel]
	if c.Mode != "queue" || !ok || !filepath.IsAbs(filename) || !(strings.HasSuffix(filename, ".jsonl") || strings.HasSuffix(filename, ".jsonl.gz")) {
		return errors.New("invalid source or unauthorized channel")
	}
	f, err := os.Open(filename)
	if err != nil {
		return errors.New("source file unavailable")
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return errors.New("unsafe source file")
	}
	var reader io.Reader = f
	if strings.HasSuffix(filename, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return errors.New("invalid source gzip")
		}
		defer gz.Close()
		reader = gz
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 65536), 256<<20)
	found := false
	for scanner.Scan() {
		if len(scanner.Bytes()) == 0 {
			continue
		}
		rec, reason := fromSource(scanner.Bytes(), p)
		if reason == "" {
			rec, reason = rec.screen()
		}
		if reason != "" {
			return errors.New("source preflight failed: " + reason)
		}
		if err := visit(rec); err != nil {
			return err
		}
		found = true
	}
	if scanner.Err() != nil || !found {
		return errors.New("empty, unreadable or oversized source")
	}
	return nil
}

func fromSource(line []byte, policy Policy) (Record, string) {
	var source struct {
		Synthetic bool              `json:"synthetic"`
		Test      bool              `json:"is_test"`
		Batch     bool              `json:"is_batch"`
		BatchID   common.RawMessage `json:"batch_id"`
		Path      string            `json:"path"`
		Status    int               `json:"status_code"`
		SessionID string            `json:"session_id"`
		Completed string            `json:"completed_at"`
		Started   string            `json:"started_at"`
		Received  string            `json:"received_at"`
		Request   common.RawMessage `json:"request"`
		Response  common.RawMessage `json:"response"`
	}
	if common.Unmarshal(line, &source) != nil {
		return Record{}, "source"
	}
	if source.Synthetic || source.Test || source.Batch || len(source.BatchID) > 0 && string(source.BatchID) != "null" {
		return Record{}, "bulk"
	}
	c := Candidate{Request: source.Request, Status: source.Status, SessionID: source.SessionID, Platform: policy.Platform, Response: source.Response}
	route, _, _ := strings.Cut(strings.TrimSpace(source.Path), "?")
	route = strings.TrimRight(route, "/")
	// Model names may contain provider names, slashes, colons or words like
	// "batches". Detect the endpoint from the API path and terminal action.
	api, target, hasModelPath := strings.Cut(route, "/models/")
	if strings.Contains(api, "/batches") || strings.HasSuffix(route, ":batchGenerateContent") {
		return Record{}, "bulk"
	}
	switch {
	case route == "/v1/responses" || route == "/responses":
		c.Format = "openai_responses"
	case route == "/v1/chat/completions" || route == "/chat/completions":
		c.Format = "openai"
	case strings.HasSuffix(route, "/messages") || strings.Contains(api, "anthropic"):
		c.Format = "claude"
	case strings.HasSuffix(route, ":generateContent") || strings.HasSuffix(route, ":streamGenerateContent") || strings.Contains(api, "vertex"):
		c.Format = "gemini"
		if hasModelPath {
			end := strings.LastIndexByte(target, ':')
			if end < 1 || (target[end+1:] != "generateContent" && target[end+1:] != "streamGenerateContent") {
				return Record{}, "model"
			}
			c.Model = target[:end]
		}
	default:
		return Record{}, "protocol"
	}
	stamp := source.Completed
	if stamp == "" {
		stamp = source.Started
	}
	if stamp == "" {
		stamp = source.Received
	}
	stamp = strings.Replace(strings.TrimSpace(stamp), " ", "T", 1)
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05Z0700", "2006-01-02T15:04:05"} {
		if when, err := time.Parse(layout, stamp); err == nil {
			c.CompletedAt = when.UnixMilli()
			break
		}
	}
	if len(source.Response) > 0 && source.Response[0] == '"' {
		var text string
		if common.Unmarshal(source.Response, &text) != nil {
			return Record{}, "response"
		}
		text = strings.TrimSpace(text)
		c.Response = []byte(text)
		c.Stream = !strings.HasPrefix(text, "{")
	}
	return c.Convert()
}
