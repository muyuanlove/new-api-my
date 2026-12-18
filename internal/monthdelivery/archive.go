package monthdelivery

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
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

// Replay must also recognize reservations created before record-boundary
// gzip flushes. Never publish a different digest under a reserved batch ID.
func Replay(date string, records int, digest string, fetch Fetch) (*Archive, error) {
	a, err := Build("", date, records, fetch)
	if err != nil && !errors.Is(err, ErrOversize) {
		return nil, err
	}
	if err == nil {
		if a.SHA256 == digest {
			return a, nil
		}
		a.Remove()
	}
	p := BatchBuffer{legacyGzip: true}
	a, err = p.collect("", date, date, records, MaxBytes, true, fetch)
	if err != nil {
		return nil, err
	}
	if a.SHA256 != digest {
		a.Remove()
		return nil, errors.New("reserved SFTP batch changed")
	}
	return a, nil
}

const TargetBytes = 92 * 1024 * 1024

// BatchBuffer belongs to one sender and one recipient. The file is a disposable
// cache: until reservation, every item stays pending in the durable outbox.
// Never flush gzip on a wake-up: retry bytes must not depend on arrival timing.
type BatchBuffer struct {
	source, date string
	legacyGzip   bool
	archive      *Archive
	digest       hash.Hash
	size         counter
	gz           *gzip.Writer
	tw           *tar.Writer
	seen         map[string]bool
}

type counter int64

func (n *counter) Write(b []byte) (int, error) { *n += counter(len(b)); return len(b), nil }

func (p *BatchBuffer) Reset() {
	if p.archive != nil {
		p.archive.Remove()
	}
	*p = BatchBuffer{}
}

func (p *BatchBuffer) Progress() (records int, compressed int64) {
	if p.archive == nil {
		return 0, 0
	}
	return len(p.archive.IDs), int64(p.size)
}

// Collect appends newly committed records. A nil archive without an error means
// the day's batch is still open. Only closed data days flush below the target.
func (p *BatchBuffer) Collect(source, date string, flush bool, fetch Fetch) (*Archive, error) {
	return p.collect("", source, date, 0, MaxBytes, flush, fetch)
}

// One-shot builds are for previews, pilots and replay of an exact reservation.
func build(dir, date string, maxRecords int, limit int64, fetch Fetch) (*Archive, error) {
	if maxRecords < 1 {
		return nil, errors.New("invalid package bounds")
	}
	var p BatchBuffer
	return p.collect(dir, date, date, maxRecords, limit, true, fetch)
}

func (p *BatchBuffer) collect(dir, source, date string, maxRecords int, limit int64, flush bool, fetch Fetch) (*Archive, error) {
	if p.archive != nil && (p.source != source || p.date != date) {
		p.Reset()
	}
	if _, err := time.Parse(DayLayout, date); err != nil || limit < 1 || limit > MaxBytes {
		return nil, errors.New("invalid package bounds")
	}
	target := limit * TargetBytes / MaxBytes
	for {
		if p.archive == nil {
			f, err := os.CreateTemp(dir, ".month-*.partial")
			if err != nil {
				return nil, err
			}
			// Previews need a real path; sender files are unlinked before writing.
			p.source, p.date = source, date
			p.archive = &Archive{File: f, unlinked: dir == "" && os.Remove(f.Name()) == nil}
			p.digest = sha256.New()
			p.gz = gzip.NewWriter(io.MultiWriter(f, p.digest, &p.size))
			p.tw = tar.NewWriter(p.gz)
			p.seen = make(map[string]bool)
		}
		if err := p.appendRecords(fetch, maxRecords, target); err != nil {
			p.Reset()
			return nil, err
		}
		if !flush && int64(p.size) < target {
			return nil, nil
		}
		a := p.archive
		err := p.finish(limit)
		*p = BatchBuffer{legacyGzip: p.legacyGzip} // hand the completed archive to the caller
		if err == nil {
			return a, nil
		}
		a.Remove()
		if !errors.Is(err, ErrOversize) || len(a.IDs) <= 1 {
			return a, err
		}
		// The last request did not fit. Publish the prefix even below target;
		// the remaining request is still in the queue, never split or skipped.
		maxRecords, flush = len(a.IDs)-1, true
	}
}

func (p *BatchBuffer) appendRecords(fetch Fetch, maxRecords int, target int64) error {
	a := p.archive
	var after int64
	if n := len(a.IDs); n > 0 {
		after = a.IDs[n-1]
	}
	for maxRecords == 0 || len(a.IDs) < maxRecords {
		id, key, data, err := fetch(after)
		if err != nil {
			return err
		}
		if id == 0 {
			break
		}
		if id <= after || p.seen[key] {
			return errors.New("duplicate or unordered delivery item")
		}
		r, err := Decode(data)
		if err != nil || r.Meta.Key() != key {
			return errors.New("delivery item failed integrity check")
		}
		if err = r.add(p.tw, p.date); err != nil {
			return err
		}
		// Measure the actual compressed stream, including short, highly
		// compressible records that would otherwise stay buffered until EOF.
		if !p.legacyGzip {
			if err := p.gz.Flush(); err != nil {
				return err
			}
		}
		p.seen[key] = true
		a.IDs = append(a.IDs, id)
		after = id
		if int64(p.size) >= target {
			break
		}
	}
	if len(a.IDs) == 0 {
		return io.EOF
	}
	return nil
}

func (p *BatchBuffer) finish(limit int64) error {
	if err := p.tw.Close(); err != nil {
		return err
	}
	if err := p.gz.Close(); err != nil {
		return err
	}
	a := p.archive
	a.Size = int64(p.size)
	if a.Size > limit {
		return ErrOversize
	}
	a.SHA256 = hex.EncodeToString(p.digest.Sum(nil))
	_, err := a.File.Seek(0, io.SeekStart)
	return err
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
