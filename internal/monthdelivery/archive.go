package monthdelivery

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
)

// Fetch returns the next independent outbox item in stable order. Empty ID
// represents EOF. The caller must support replay if the final gzip is too big.
type Fetch func(after int64) (id int64, key string, payload []byte, err error)
type Archive struct {
	File     *os.File
	IDs      []int64
	Size     int64
	SHA256   string
	unlinked bool
}

func (a *Archive) Remove() {
	if a.File != nil {
		_ = a.File.Close()
		if !a.unlinked {
			_ = os.Remove(a.File.Name())
		}
	}
}

var ErrOversize = errors.New("single request exceeds compressed package limit")

func Build(dir, date string, maxRecords int, fetch Fetch) (*Archive, error) {
	return build(dir, date, maxRecords, MaxBytes, fetch)
}

func build(dir, date string, maxRecords int, limit int64, fetch Fetch) (*Archive, error) {
	if _, err := time.Parse(DayLayout, date); err != nil || maxRecords < 1 || limit < 1 || limit > MaxBytes {
		return nil, errors.New("invalid package bounds")
	}
	for {
		f, err := os.CreateTemp(dir, ".month-*.partial")
		if err != nil {
			return nil, err
		}
		// Network staging needs only a file descriptor. Unlink it before any
		// private bytes are written where supported, so even SIGKILL cannot
		// leave a readable package behind. Operator previews need a real path.
		a := &Archive{File: f, unlinked: dir == "" && os.Remove(f.Name()) == nil}
		err = a.write(date, maxRecords, limit, fetch)
		if err == nil {
			return a, nil
		}
		a.Remove()
		if !errors.Is(err, ErrOversize) || len(a.IDs) <= 1 {
			return a, err
		}
		// A record cannot be split. Retry the prefix without the last item.
		maxRecords = len(a.IDs) - 1
	}
}

type counter int64

func (n *counter) Write(b []byte) (int, error) { *n += counter(len(b)); return len(b), nil }

func (a *Archive) write(date string, maxRecords int, limit int64, fetch Fetch) error {
	var size counter
	digest := sha256.New()
	gz := gzip.NewWriter(io.MultiWriter(a.File, digest, &size))
	tw := tar.NewWriter(gz)
	seen := map[string]bool{}
	var after int64
	for len(a.IDs) < maxRecords {
		id, key, data, err := fetch(after)
		if err != nil {
			return err
		}
		if id == 0 {
			break
		}
		if id <= after || seen[key] {
			return errors.New("duplicate or unordered delivery item")
		}
		r, err := Decode(data)
		if err != nil || r.Meta.Key() != key {
			return errors.New("delivery item failed integrity check")
		}
		if err = r.add(tw, date); err != nil {
			return err
		}
		seen[key] = true
		a.IDs = append(a.IDs, id)
		after = id
		if int64(size) >= limit*92/100 {
			break
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	a.Size = int64(size)
	if a.Size > limit {
		return ErrOversize
	}
	if len(a.IDs) == 0 {
		return io.EOF
	}
	a.SHA256 = hex.EncodeToString(digest.Sum(nil))
	if _, err := a.File.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return nil
}

func (r Record) add(tw *tar.Writer, date string) error {
	m := r.Meta
	if _, err := time.Parse(TimeLayout, m.RequestTime); err != nil || !validRequestID(m.Protocol, m.RequestID) || m.ProviderCode != ProviderCode ||
		!ValidPlatform(m.Platform) || m.HTTPStatus < 100 || m.HTTPStatus > 599 || m.InputTokens < 0 || m.OutputTokens < 0 || strings.TrimSpace(m.ModelName) == "" {
		return errors.New("invalid delivery metadata")
	}
	switch m.Protocol {
	case "OPENAI_RESPONSES", "OPENAI", "ANTHROPIC", "VERTEX":
	default:
		return errors.New("unsupported delivery protocol")
	}
	// The supplier pins the date to the destination directory on backfill.
	// The batch ledger keeps the real source date alongside it.
	m.RequestTime = date + m.RequestTime[len(DayLayout):]
	meta, err := common.MarshalJSONText(m)
	if err != nil {
		return err
	}
	if _, _, reason := checkRequest(r.Request, m.ModelName); reason != "" {
		return errors.New("invalid business request")
	}
	name := "biz_response.json"
	o := observed{protocol: m.Protocol}
	switch m.RequestMode {
	case "STREAM":
		name = "biz_stream_response.jsonl"
		for line := range bytes.Lines(r.Response) {
			if reason := o.add(bytes.TrimSpace(line), true); reason != "" {
				return fmt.Errorf("invalid stream event: %s", reason)
			}
		}
	case "SYNC":
		if reason := o.add(r.Response, false); reason != "" {
			return errors.New("invalid business response")
		}
	default:
		return errors.New("unsupported request mode")
	}
	if o.id != m.RequestID || !o.hasUsage || o.in != m.InputTokens || o.out != m.OutputTokens {
		return errors.New("response metadata mismatch")
	}
	root := m.RequestID + "/"
	if err := tw.WriteHeader(&tar.Header{Name: root, Mode: 0700, Typeflag: tar.TypeDir}); err != nil {
		return err
	}
	for _, part := range []struct {
		name string
		data []byte
	}{{"metadata.json", meta}, {"biz_request.json", r.Request}, {name, r.Response}} {
		if err := tw.WriteHeader(&tar.Header{Name: root + part.name, Mode: 0600, Size: int64(len(part.data)), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		if _, err := tw.Write(part.data); err != nil {
			return err
		}
	}
	return nil
}

func PackageName(id int64) string { return fmt.Sprintf("batch_%05d.tar.gz", id) }
func BackfillNote(source, date string, id int64) string {
	if source == date {
		return ""
	}
	return strings.Join([]string{PackageName(id), "actual data date:", source, "delivery directory:", date}, " ")
}
