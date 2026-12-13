package conversation_log_setting

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"os"
	"strings"
)

const proxyKeyFile = ".s3-proxy.key"

var errProxySecret = errors.New("Cannot access the S3 proxy encryption key. Check CRYPTO_SECRET or the persistent data directory")

// The application's default session/crypto secret may be regenerated on
// restart. Use a configured stable secret or a protected per-installation
// key in the working directory (/data in Docker), never an ephemeral key.
func proxyLocalKey(create bool) ([]byte, error) {
	info, err := os.Lstat(proxyKeyFile)
	if create && os.IsNotExist(err) {
		// Publish only a fully written file, without replacing an existing key
		// if another process shares the persistent volume.
		tmp, createErr := os.CreateTemp(".", ".s3-proxy-key-*")
		if createErr != nil {
			return nil, createErr
		}
		defer os.Remove(tmp.Name())
		var key [32]byte
		rand.Read(key[:])
		_, writeErr := tmp.Write(key[:])
		syncErr := tmp.Sync()
		closeErr := tmp.Close()
		if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
			return nil, err
		}
		if err := os.Link(tmp.Name(), proxyKeyFile); err != nil && !os.IsExist(err) {
			return nil, err
		}
		info, err = os.Lstat(proxyKeyFile)
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != 32 {
		return nil, errProxySecret
	}
	return os.ReadFile(proxyKeyFile)
}

func proxyAEAD(source string, create bool) (cipher.AEAD, error) {
	var key []byte
	var err error
	switch source {
	case "env1":
		secret := os.Getenv("CRYPTO_SECRET")
		if secret == "" {
			return nil, errProxySecret
		}
		key, err = hkdf.Key(sha256.New, []byte(secret), nil, "new-api/s3-proxy/v1", 32)
	case "file1":
		key, err = proxyLocalKey(create)
	default:
		return nil, errProxySecret
	}
	if err != nil || len(key) != 32 {
		return nil, errProxySecret
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errProxySecret
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (p S3ProxySetting) binding() []byte {
	return []byte(p.URL + "\x00" + p.Username)
}

func (p *S3ProxySetting) seal() error {
	source := "file1"
	if os.Getenv("CRYPTO_SECRET") != "" {
		source = "env1"
	}
	gcm, err := proxyAEAD(source, true)
	if err != nil {
		return errProxySecret
	}
	sealed := gcm.Seal(nil, nil, []byte(p.Password), p.binding())
	p.SealedPassword = source + "." + base64.RawURLEncoding.EncodeToString(sealed)
	p.Password = ""
	return nil
}

func (p S3ProxySetting) open() (string, error) {
	source, data, ok := strings.Cut(p.SealedPassword, ".")
	if !ok || len(data) > 512 {
		return "", errProxySecret
	}
	gcm, err := proxyAEAD(source, false)
	if err != nil {
		return "", errProxySecret
	}
	sealed, err := base64.RawURLEncoding.DecodeString(data)
	if err != nil {
		return "", errProxySecret
	}
	raw, err := gcm.Open(nil, nil, sealed, p.binding())
	if err != nil || len(raw) == 0 {
		return "", errProxySecret
	}
	return string(raw), nil
}
