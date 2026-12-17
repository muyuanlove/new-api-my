package monthdelivery

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"

	"github.com/QuantumNous/new-api/common"
)

// These are the receiver's contract, not arbitrary paths or protocol options.
const (
	ProviderCode   = "month"
	UploadRoot     = "/upload"
	SFTPPort       = 22
	connectionFile = ".sftp-connection.json"
	connectionKey  = ".sftp-connection.key"
)

type Connection struct {
	Host      string `json:"host"`
	Username  string `json:"username"`
	Port      int    `json:"port"`
	Protocol  string `json:"protocol"`
	Directory string `json:"directory"`
	Provider  string `json:"provider_code"`
}

type ConnectionView struct {
	Connection
	Saved    bool   `json:"password_saved"`
	Revision string `json:"revision"`
}

type ConnectionUpdate struct {
	Connection
	Password string `json:"password"`
	Revision string `json:"revision"`
}

type storedConnection struct {
	Connection
	Sealed   string              `json:"sealed"`
	Delivery *deliveryPermission `json:"delivery,omitempty"`
}

// Missing permission is the original, connection-only file format.
// The enabled flag and the exact authorized sources are authenticated with
// the recipient. Editing the JSON must never grant permission to deliver.
type deliveryPermission struct {
	Enabled  bool  `json:"enabled"`
	Channels []int `json:"channels"`
}

func (s storedConnection) associatedData() ([]byte, error) {
	if s.Delivery == nil {
		return common.Marshal(s.Connection)
	}
	return common.Marshal(struct {
		Connection
		Delivery *deliveryPermission `json:"delivery"`
	}{s.Connection, s.Delivery})
}

var (
	connectionMu         sync.Mutex
	ErrConnection        = errors.New("invalid SFTP connection")
	ErrStaleConnection   = errors.New("SFTP connection changed")
	ErrConnectionStorage = errors.New("SFTP connection storage unavailable")
	dnsLabel             = regexp.MustCompile("^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$")
	account              = regexp.MustCompile("^[a-zA-Z0-9_][a-zA-Z0-9_.@-]{0,127}$")
)

func connectionDefaults() Connection {
	return Connection{Port: SFTPPort, Protocol: "SFTP", Directory: UploadRoot, Provider: ProviderCode}
}

func (c Connection) valid() bool {
	if c.Port != SFTPPort || c.Protocol != "SFTP" || c.Directory != UploadRoot || c.Provider != ProviderCode || !account.MatchString(c.Username) || len(c.Host) > 253 {
		return false
	}
	if ip, err := netip.ParseAddr(c.Host); err == nil {
		return ip.Zone() == "" && ip.Unmap().IsGlobalUnicast() && !ip.Unmap().IsPrivate()
	}
	labels := strings.Split(c.Host, ".")
	if len(labels) < 2 || strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return false
	}
	for _, label := range labels {
		if !dnsLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func readPrivate(name string, max int64) ([]byte, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > max {
		return nil, ErrConnectionStorage
	}
	return os.ReadFile(name)
}

func publishPrivate(name string, data []byte, replace bool) error {
	f, err := os.CreateTemp(".", ".sftp-connection-*")
	if err != nil {
		return ErrConnectionStorage
	}
	defer os.Remove(f.Name())
	_, w := f.Write(data)
	if errors.Join(w, f.Sync(), f.Close()) != nil {
		return ErrConnectionStorage
	}
	if replace {
		return os.Rename(f.Name(), name)
	}
	return os.Link(f.Name(), name)
}

func connectionCipher(source string, create bool) (cipher.AEAD, error) {
	var key []byte
	var err error
	switch source {
	case "env1":
		secret := os.Getenv("CRYPTO_SECRET")
		if secret == "" {
			return nil, ErrConnectionStorage
		}
		key, err = hkdf.Key(sha256.New, []byte(secret), nil, "new-api/sftp/connection/v1", 32)
	case "file1":
		key, err = readPrivate(connectionKey, 32)
		if create && os.IsNotExist(err) {
			var fresh [32]byte
			rand.Read(fresh[:])
			defer clear(fresh[:])
			if err = publishPrivate(connectionKey, fresh[:], false); err != nil && !os.IsExist(err) {
				return nil, ErrConnectionStorage
			}
			key, err = readPrivate(connectionKey, 32)
		}
	default:
		return nil, ErrConnectionStorage
	}
	defer clear(key)
	if err != nil || len(key) != 32 {
		return nil, ErrConnectionStorage
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrConnectionStorage
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (s storedConnection) password() (string, error) {
	source, encoded, ok := strings.Cut(s.Sealed, ".")
	if !ok {
		return "", ErrConnectionStorage
	}
	gcm, err := connectionCipher(source, false)
	if err != nil {
		return "", ErrConnectionStorage
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return "", ErrConnectionStorage
	}
	aad, err := s.associatedData()
	if err != nil {
		return "", ErrConnectionStorage
	}
	plain, err := gcm.Open(nil, nil, raw, aad)
	if err != nil || len(plain) == 0 {
		return "", ErrConnectionStorage
	}
	defer clear(plain)
	return string(plain), nil
}

func readConnection() (storedConnection, string, error) {
	raw, err := readPrivate(connectionFile, 16384)
	if os.IsNotExist(err) {
		return storedConnection{Connection: connectionDefaults()}, "initial", nil
	}
	var s storedConnection
	if err != nil || common.Unmarshal(raw, &s) != nil || !s.valid() || s.Sealed == "" {
		return storedConnection{}, "", ErrConnectionStorage
	}
	sum := sha256.Sum256(raw)
	return s, hex.EncodeToString(sum[:]), nil
}

// Neither a password nor its ciphertext is part of the status response.
func ConnectionStatus() (ConnectionView, error) {
	s, rev, err := readConnection()
	if err != nil {
		return ConnectionView{}, err
	}
	return ConnectionView{Connection: s.Connection, Saved: s.Sealed != "", Revision: rev}, nil
}

func SaveConnection(u ConnectionUpdate) (ConnectionView, error) {
	connectionMu.Lock()
	defer connectionMu.Unlock()
	u.Host = strings.TrimSpace(u.Host)
	u.Username = strings.TrimSpace(u.Username)
	if !u.valid() || len(u.Password) > 4096 || strings.ContainsAny(u.Password, "\x00\r\n") {
		return ConnectionView{}, ErrConnection
	}
	previous, rev, err := readConnection()
	if err != nil {
		return ConnectionView{}, err
	}
	if rev != u.Revision {
		return ConnectionView{}, ErrStaleConnection
	}
	if u.Password == "" {
		if previous.Connection != u.Connection || previous.Sealed == "" {
			return ConnectionView{}, ErrConnection
		}
		if _, err := previous.password(); err != nil {
			return ConnectionView{}, err
		}
		return ConnectionStatus()
	}
	next := storedConnection{Connection: u.Connection}
	if previous.Connection == u.Connection && previous.Delivery != nil {
		if _, err := previous.password(); err != nil {
			return ConnectionView{}, err
		}
		next.Delivery = previous.Delivery
	}
	return saveSealed(next, u.Password)
}

// SwitchDelivery never accepts a password or destination from the toggle.
func SwitchDelivery(revision string, enabled bool, channels []int) (ConnectionView, error) {
	connectionMu.Lock()
	defer connectionMu.Unlock()
	s, rev, err := readConnection()
	if err != nil {
		return ConnectionView{}, err
	}
	if rev != revision {
		return ConnectionView{}, ErrStaleConnection
	}
	if s.Sealed == "" || (enabled && len(channels) == 0) {
		return ConnectionView{}, ErrConnection
	}
	password, err := s.password()
	if err != nil {
		return ConnectionView{}, err
	}
	if !enabled && s.Delivery != nil {
		channels = s.Delivery.Channels
	}
	s.Delivery = &deliveryPermission{Enabled: enabled, Channels: channels}
	return saveSealed(s, password)
}

func saveSealed(s storedConnection, password string) (ConnectionView, error) {
	source := "file1"
	if os.Getenv("CRYPTO_SECRET") != "" {
		source = "env1"
	}
	gcm, err := connectionCipher(source, true)
	if err != nil {
		return ConnectionView{}, ErrConnectionStorage
	}
	aad, err := s.associatedData()
	if err != nil {
		return ConnectionView{}, ErrConnectionStorage
	}
	sealed := gcm.Seal(nil, nil, []byte(password), aad)
	s.Sealed = source + "." + base64.RawURLEncoding.EncodeToString(sealed)
	raw, err := common.Marshal(s)
	if err != nil || len(raw) > 16384 || publishPrivate(connectionFile, raw, true) != nil {
		return ConnectionView{}, ErrConnectionStorage
	}
	return ConnectionStatus()
}

// Validate the actual dial address after DNS resolution, before any TCP traffic.
func publicSFTPDestination(_ context.Context, _, addr string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(addr)
	ip := ap.Addr().Unmap()
	if err != nil || ap.Port() != SFTPPort || !ip.IsGlobalUnicast() || ip.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
		return ErrConnection
	}
	return nil
}

// An existing operator-specified account is a restriction, not a credential
// template. Never reuse its password file for a dashboard-provided account.
func OperatorRecipient(filename string) (Connection, error) {
	c := connectionDefaults()
	if filename == "" {
		return c, nil
	}
	data, err := os.ReadFile(filename)
	var cfg Config
	if err != nil || len(data) > 1024*1024 || common.Unmarshal(data, &cfg) != nil {
		return Connection{}, ErrConnectionStorage
	}
	c.Host, c.Username = cfg.Host, cfg.Username
	return c, nil
}
