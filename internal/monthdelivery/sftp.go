package monthdelivery

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

type Policy struct {
	Platform string   `json:"platform"`
	Models   []string `json:"models"`
}

// Delivery mode, host pin and authorized channels are operator policy only.
// A dashboard connection may supply the recipient but never expand this policy.
type Config struct {
	dashboard    *storedConnection
	Mode         string         `json:"mode"`
	Host         string         `json:"host"`
	Username     string         `json:"username"`
	PasswordFile string         `json:"password_file"`
	Fingerprint  string         `json:"host_key_sha256"`
	Channels     map[int]Policy `json:"channels"`
	Scope        string         `json:"-"`
	AutoDetect   bool           `json:"-"`
}

func LoadConfig(filename string) (Config, error) {
	var c Config
	if !filepath.IsAbs(filename) {
		return Config{}, errors.New("SFTP configuration requires an absolute path")
	}
	data, err := os.ReadFile(filename)
	if err != nil || len(data) > 1024*1024 || common.Unmarshal(data, &c) != nil {
		return Config{}, errors.New("invalid delivery configuration")
	}
	stored, _, err := readConnection()
	if err != nil {
		return Config{}, err
	}
	if stored.Sealed != "" {
		if (c.Host != "" && c.Host != stored.Host) || (c.Username != "" && c.Username != stored.Username) {
			return Config{}, ErrConnection
		}
		c.Host, c.Username = stored.Host, stored.Username
		c.dashboard = &stored
		c.PasswordFile = ""
	}
	if c.Mode != "pilot" && c.Mode != "automatic" && c.Mode != "queue" {
		return Config{}, errors.New("invalid delivery mode")
	}
	if strings.TrimSpace(c.Host) == "" || strings.ContainsAny(c.Host, "/ @:\r\n") || strings.TrimSpace(c.Username) == "" || len(c.Channels) == 0 {
		return Config{}, errors.New("missing delivery recipient or policy")
	}
	for id, p := range c.Channels {
		if id <= 0 || !ValidPlatform(p.Platform) || len(p.Models) == 0 {
			return Config{}, errors.New("invalid delivery policy")
		}
		for _, m := range p.Models {
			if strings.TrimSpace(m) == "" || strings.Contains(m, "*") {
				return Config{}, errors.New("invalid official model")
			}
		}
	}
	if c.Mode != "queue" {
		hash, ok := strings.CutPrefix(c.Fingerprint, "SHA256:")
		key, err := base64.RawStdEncoding.DecodeString(hash)
		if !ok || err != nil || len(key) != sha256.Size || (c.dashboard == nil && !filepath.IsAbs(c.PasswordFile)) {
			return Config{}, errors.New("missing SFTP pin or secret file")
		}
	}
	c.assignScope()
	return c, nil
}

// This is the verified month receiver's public Ed25519 host-key fingerprint.
// It is not a login secret. Never trust a key supplied by the settings form.
const receiverFingerprint = "SHA256:IJqTlOT59lzmOCTIAlawpu9Gq3JjBxqpAgM4RJQ21po"

// RuntimeConfig leaves legacy operator policies intact. With no operator
// file, a saved connection alone does not grant delivery permission.
func RuntimeConfig(filename string) (*Config, error) {
	if filename != "" {
		cfg, err := LoadConfig(filename)
		if err != nil {
			return nil, err
		}
		return &cfg, nil
	}
	s, _, err := readConnection()
	if err != nil || s.Delivery == nil || !s.Delivery.Enabled {
		return nil, err
	}
	if _, err = s.password(); err != nil {
		return nil, err
	}
	if len(s.Delivery.Channels) == 0 {
		return nil, ErrConnection
	}
	c := Config{dashboard: &s, Mode: "automatic", Host: s.Host, Username: s.Username,
		Fingerprint: receiverFingerprint, AutoDetect: true, Channels: make(map[int]Policy, len(s.Delivery.Channels))}
	for _, id := range s.Delivery.Channels {
		if id <= 0 {
			return nil, ErrConnection
		}
		c.Channels[id] = Policy{}
	}
	c.assignScope()
	return &c, nil
}

func (c *Config) assignScope() {
	// Changes to the recipient or authorized data set quarantine old items.
	// Password rotation, pilot approval and pin renewal do not change ownership.
	ids := make([]int, 0, len(c.Channels))
	for id := range c.Channels {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	h := sha256.New()
	for _, s := range []string{trajectoryVersion, c.Host, c.Username} {
		fmt.Fprintf(h, "%q\n", s)
	}
	for _, id := range ids {
		p := c.Channels[id]
		slices.Sort(p.Models)
		fmt.Fprintf(h, "%d %q %q\n", id, p.Platform, p.Models)
	}
	c.Scope = hex.EncodeToString(h.Sum(nil))
}

type Remote struct {
	client *sftp.Client
	conn   net.Conn
	stop   func() bool
}

func (c Config) Dial(ctx context.Context) (*Remote, error) {
	if c.Mode != "automatic" && c.Mode != "pilot" {
		return nil, errors.New("delivery disabled")
	}
	addr := net.JoinHostPort(c.Host, strconv.Itoa(SFTPPort))
	d := net.Dialer{Timeout: 15 * time.Second}
	if c.dashboard != nil {
		if c.Host != c.dashboard.Host || c.Username != c.dashboard.Username {
			return nil, ErrConnection
		}
		d.ControlContext = publicSFTPDestination
	}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, errors.New("SFTP connection failed")
	}
	return c.connect(ctx, conn, addr)
}

func (c Config) connect(ctx context.Context, conn net.Conn, addr string) (*Remote, error) {
	r := &Remote{conn: conn, stop: context.AfterFunc(ctx, func() { _ = conn.Close() })}
	defer func() {
		if r.client == nil {
			r.Close()
		}
	}()
	if err := conn.SetDeadline(time.Now().Add(25 * time.Second)); err != nil {
		return nil, err
	}
	cfg := &ssh.ClientConfig{
		User: c.Username,
		HostKeyCallback: func(_ string, _ net.Addr, pub ssh.PublicKey) error {
			if ssh.FingerprintSHA256(pub) != c.Fingerprint {
				return errors.New("SFTP host key mismatch")
			}
			return nil
		},
		Auth: []ssh.AuthMethod{ssh.PasswordCallback(func() (string, error) {
			// The SSH handshake verifies the server key before asking for a password.
			if c.dashboard != nil {
				return c.dashboard.password()
			}
			f, err := os.Open(c.PasswordFile)
			if err != nil {
				return "", errors.New("SFTP password file unavailable")
			}
			defer f.Close()
			st, err := f.Stat()
			if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 4096 {
				return "", errors.New("unsafe SFTP password file")
			}
			data, err := io.ReadAll(io.LimitReader(f, 4097))
			defer clear(data)
			password := bytes.TrimRight(data, "\r\n")
			if err != nil || len(password) == 0 || len(data) > 4096 {
				return "", errors.New("invalid SFTP password file")
			}
			return string(password), nil
		})},
	}
	if c.AutoDetect {
		// Prefer exactly the verified algorithm even on multi-key servers.
		cfg.HostKeyAlgorithms = []string{ssh.KeyAlgoED25519}
	}
	cc, ch, req, err := ssh.NewClientConn(conn, addr, cfg)
	if err != nil {
		return nil, errors.New("SFTP host verification or authentication failed")
	}
	client, err := sftp.NewClient(ssh.NewClient(cc, ch, req), sftp.UseConcurrentWrites(true), sftp.MaxConcurrentRequestsPerFile(32))
	if err != nil {
		return nil, errors.New("SFTP subsystem unavailable")
	}
	r.client = client
	return r, nil
}

func (r *Remote) Close() {
	r.stop()
	_ = r.conn.Close()
	if r.client != nil {
		_ = r.client.Close()
	}
}

// A slow, healthy upload can easily exceed ten minutes. Keep a rolling idle
// deadline instead of limiting the whole package. ReadFromWithConcurrency
// uses a single source reader and a bounded number of outstanding writes.
type uploadReader struct {
	io.Reader
	conn net.Conn
}

const transferIdleLimit = 5 * time.Minute

func (src uploadReader) Read(p []byte) (int, error) {
	n, err := src.Reader.Read(p)
	if n > 0 {
		if deadlineErr := src.conn.SetDeadline(time.Now().Add(transferIdleLimit)); deadlineErr != nil {
			return 0, deadlineErr
		}
	}
	return n, err
}

// Stage a private, exclusive file. The final name is never visible until a
// complete close, size check and durable publishing marker. No overwrite.
func (r *Remote) stage(dir string, src io.Reader, size int64) (string, error) {
	tmp := path.Join(dir, "."+rand.Text()+".part")
	f, err := r.client.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY)
	if err != nil {
		return "", err
	}
	n, writeErr := f.ReadFromWithConcurrency(uploadReader{Reader: src, conn: r.conn}, 32)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil || n != size {
		_ = r.client.Remove(tmp)
		return "", errors.New("incomplete SFTP transfer")
	}
	st, err := r.client.Lstat(tmp)
	if err != nil || !st.Mode().IsRegular() || st.Size() != size {
		_ = r.client.Remove(tmp)
		return "", errors.New("SFTP size mismatch")
	}
	return tmp, nil
}

func (r *Remote) Publish(a *Archive, day, source string, id int64, mark func() error) error {
	if _, err := time.Parse(DayLayout, day); err != nil || id <= 0 || a.Size <= 0 || a.Size > MaxBytes {
		return errors.New("invalid SFTP package")
	}
	if _, err := time.Parse(DayLayout, source); err != nil {
		return errors.New("invalid source date")
	}
	if err := r.conn.SetDeadline(time.Now().Add(transferIdleLimit)); err != nil {
		return err
	}
	dir := path.Join(UploadRoot, day)
	if err := r.client.Mkdir(dir); err != nil {
		st, e := r.client.Lstat(dir)
		if e != nil || !st.IsDir() {
			return errors.New("SFTP directory unavailable")
		}
	}
	name := path.Join(dir, PackageName(id))
	if _, err := r.client.Lstat(name); !os.IsNotExist(err) {
		return errors.New("SFTP destination not empty")
	}
	if _, err := a.File.Seek(0, io.SeekStart); err != nil {
		return err
	}
	sum := sha256.New()
	tmp, err := r.stage(dir, io.TeeReader(a.File, sum), a.Size)
	if err != nil {
		return err
	}
	defer r.client.Remove(tmp)
	if hex.EncodeToString(sum.Sum(nil)) != a.SHA256 {
		return errors.New("local archive changed")
	}
	// Historical packages need a separate explanation, never another tar member.
	if note := BackfillNote(source, day, id); note != "" {
		noteName := name + ".note.txt"
		if existing, e := r.client.Open(noteName); e == nil {
			got, readErr := io.ReadAll(io.LimitReader(existing, int64(len(note)+1)))
			_ = existing.Close()
			if readErr != nil || string(got) != note {
				return errors.New("conflicting backfill note")
			}
		} else if os.IsNotExist(e) {
			staged, e := r.stage(dir, strings.NewReader(note), int64(len(note)))
			if e != nil {
				return e
			}
			defer r.client.Remove(staged)
			if e = r.client.Rename(staged, noteName); e != nil {
				return e
			}
		} else {
			return e
		}
	}
	if err = mark(); err != nil {
		return err
	}
	return r.client.Rename(tmp, name)
}

func (r *Remote) Returns(ctx context.Context, day string) (map[string]bool, error) {
	if _, err := time.Parse(DayLayout, day); err != nil {
		return nil, err
	}
	if err := r.conn.SetDeadline(time.Now().Add(45 * time.Second)); err != nil {
		return nil, err
	}
	files, err := r.client.ReadDirContext(ctx, path.Join(UploadRoot, day))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	names := make(map[string]bool)
	for _, f := range files {
		if f.Mode().IsRegular() && strings.HasSuffix(f.Name(), ".reason.txt") {
			names[f.Name()] = true
		}
	}
	return names, nil
}
