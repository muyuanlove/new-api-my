package conversation_log_setting

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// Password is input-only. A settings response carries only an opaque reference
// to the current sealed value; neither form is accepted by generic option writes.
type S3ProxySetting struct {
	URL            string `json:"url"`
	Username       string `json:"username"`
	Password       string `json:"password,omitempty"`
	PasswordRef    string `json:"password_ref,omitempty"`
	SealedPassword string `json:"sealed_password,omitempty"`
}

var (
	errProxyAddress     = errors.New("S3 proxy must be an HTTP, HTTPS or SOCKS5 URL with host and port, without credentials or path")
	errProxyCredentials = errors.New("Enter both the S3 proxy username and password, or leave both empty")
	errProxyChanged     = errors.New("The saved S3 proxy credentials changed. Re-enter the proxy password")
	errProxyHTTPS       = errors.New("An S3 proxy requires an HTTPS storage endpoint")
)

// Parse separately from the credentials so URL parse errors can never contain
// userinfo. net/http uses CONNECT for HTTPS and its own SOCKS5 handshake.
func (p S3ProxySetting) address() (*url.URL, error) {
	raw := strings.TrimSpace(p.URL)
	if raw == "" {
		return nil, nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "socks5") ||
		u.Hostname() == "" || u.User != nil || u.Opaque != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") ||
		u.ForceQuery || u.RawQuery != "" || strings.Contains(raw, "#") || strings.Contains(u.Hostname(), "%") {
		return nil, errProxyAddress
	}
	_, rawPort, err := net.SplitHostPort(u.Host)
	if err != nil {
		return nil, errProxyAddress
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil || port < 1 || port > 65535 {
		return nil, errProxyAddress
	}
	u.Path = ""
	return u, nil
}

func (p S3ProxySetting) Validate(endpoint string) error {
	u, err := p.address()
	if err != nil {
		return err
	}
	auth := p.Username != "" || p.Password != "" || p.PasswordRef != "" || p.SealedPassword != ""
	if u == nil {
		if auth {
			return errProxyCredentials
		}
		return nil
	}
	if auth {
		count := 0
		for _, v := range []string{p.Password, p.PasswordRef, p.SealedPassword} {
			if v != "" {
				count++
			}
		}
		if count != 1 || strings.TrimSpace(p.Username) == "" || len(p.Username) > 255 || len(p.Password) > 255 ||
			strings.Contains(p.Username, ":") || strings.IndexFunc(p.Username, unicode.IsControl) >= 0 ||
			strings.IndexFunc(p.Password, unicode.IsControl) >= 0 {
			return errProxyCredentials
		}
	}
	if strings.TrimSpace(endpoint) != "" {
		raw := strings.TrimSpace(endpoint)
		if !strings.Contains(raw, "://") {
			raw = "https://" + raw
		}
		target, err := url.Parse(raw)
		if err != nil || target.Scheme != "https" || target.Hostname() == "" || target.User != nil {
			return errProxyHTTPS
		}
	}
	return nil
}

func (p S3ProxySetting) TransportURL(endpoint string) (*url.URL, error) {
	if err := p.Validate(endpoint); err != nil {
		return nil, err
	}
	u, err := p.address()
	if err != nil || u == nil || p.Username == "" {
		return u, err
	}
	if p.PasswordRef != "" {
		return nil, errProxyChanged
	}
	password := p.Password
	if p.SealedPassword != "" {
		password, err = p.open()
		if err != nil {
			return nil, err
		}
	}
	u.User = url.UserPassword(p.Username, password)
	return u, nil
}

func (p S3ProxySetting) reference() string {
	if p.SealedPassword == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(p.SealedPassword))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (s *S3Setting) proxies() []*S3ProxySetting {
	all := []*S3ProxySetting{&s.Proxy}
	for i := range s.AdditionalTargets {
		all = append(all, &s.AdditionalTargets[i].Proxy)
	}
	return all
}

func (s *S3Setting) ValidateStoredProxies() error {
	for _, p := range s.proxies() {
		if p.Password != "" || p.PasswordRef != "" {
			return errProxyCredentials
		}
	}
	return nil
}

// RedactProxyPasswords operates on a detached GetSetting snapshot only.
func (s *S3Setting) RedactProxyPasswords() {
	for _, p := range s.proxies() {
		p.PasswordRef = p.reference()
		p.Password = ""
		p.SealedPassword = ""
	}
}

// ResolveProxyPasswords looks up a saved password by its random ciphertext
// fingerprint, never by row position. Both server and account must still match.
func (s *S3Setting) ResolveProxyPasswords(saved S3Setting, persist bool) error {
	prior := saved.proxies()
	for _, p := range s.proxies() {
		p.URL = strings.TrimSpace(p.URL)
		if p.SealedPassword != "" {
			return errProxyChanged
		}
		if p.PasswordRef != "" {
			for _, stored := range prior {
				if stored.URL == p.URL && stored.Username == p.Username && stored.reference() == p.PasswordRef {
					p.SealedPassword = stored.SealedPassword
					p.PasswordRef = ""
					break
				}
			}
			if p.PasswordRef != "" {
				return errProxyChanged
			}
		} else if persist && p.Password != "" {
			if err := p.seal(); err != nil {
				return err
			}
		}
	}
	return nil
}
