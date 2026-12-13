package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	conv "github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Accept exactly one tunnel to a fixed local test server. Neither target nor
// data is forwarded until the expected proxy-only handshake has been seen.
func s3TestTunnel(t *testing.T, server *httptest.Server, scheme string, authenticated bool) (conv.S3ProxySetting, <-chan error) {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	origin := server.Listener.Addr().String()
	if scheme == "https" {
		l = tls.NewListener(l, server.TLS.Clone())
	}
	t.Cleanup(func() { _ = l.Close() })
	proxy := conv.S3ProxySetting{URL: scheme + "://" + l.Addr().String()}
	if authenticated {
		proxy.Username = "fixture"
		proxy.Password = "p%:@/+?#"
	}
	done := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		if scheme == "http" || scheme == "https" {
			req, err := http.ReadRequest(bufio.NewReader(c))
			if err != nil {
				done <- err
				return
			}
			want := ""
			if authenticated {
				want = "Basic " + base64.StdEncoding.EncodeToString([]byte(proxy.Username+":"+proxy.Password))
			}
			if req.Method != http.MethodConnect || req.Host != origin || req.Header.Get("Proxy-Authorization") != want ||
				req.Header.Get("Authorization") != "" || req.Header.Get("X-Amz-Date") != "" || req.Header.Get("X-Amz-Content-Sha256") != "" {
				done <- fmt.Errorf("expected only a proxy-authenticated CONNECT to the origin")
				return
			}
			_, err = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			if err != nil {
				done <- err
				return
			}
		} else if err := s3TestSOCKSHandshake(c, origin, proxy); err != nil {
			done <- err
			return
		}
		// The next byte must be a TLS handshake, not a plaintext signed PUT.
		client := bufio.NewReader(c)
		first, err := client.Peek(1)
		if err != nil || first[0] != 22 {
			done <- fmt.Errorf("not a TLS handshake")
			return
		}
		upstream, err := net.DialTimeout("tcp", origin, 2*time.Second)
		if err != nil {
			done <- err
			return
		}
		defer upstream.Close()
		_ = upstream.SetDeadline(time.Now().Add(10 * time.Second))
		done <- nil
		go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
		_, _ = io.Copy(c, upstream)
	}()
	return proxy, done
}

func s3TestSOCKSHandshake(c net.Conn, origin string, proxy conv.S3ProxySetting) error {
	var greeting [2]byte
	if _, err := io.ReadFull(c, greeting[:]); err != nil {
		return err
	}
	methods := make([]byte, greeting[1])
	if _, err := io.ReadFull(c, methods); err != nil {
		return err
	}
	method := byte(0)
	if proxy.Username != "" {
		method = 2
	}
	if greeting[0] != 5 || !bytes.Contains(methods, []byte{method}) {
		return fmt.Errorf("missing SOCKS5 authentication method")
	}
	if _, err := c.Write([]byte{5, method}); err != nil {
		return err
	}
	if method == 2 {
		want := append([]byte{1, byte(len(proxy.Username))}, proxy.Username...)
		want = append(append(want, byte(len(proxy.Password))), proxy.Password...)
		got := make([]byte, len(want))
		if _, err := io.ReadFull(c, got); err != nil {
			return err
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("incorrect SOCKS5 credentials")
		}
		if _, err := c.Write([]byte{1, 0}); err != nil {
			return err
		}
	}
	var request [10]byte
	if _, err := io.ReadFull(c, request[:]); err != nil {
		return err
	}
	if !bytes.Equal(request[:4], []byte{5, 1, 0, 1}) || fmt.Sprintf("%s:%d", net.IP(request[4:8]), binary.BigEndian.Uint16(request[8:])) != origin {
		return fmt.Errorf("unexpected SOCKS5 destination")
	}
	request[1] = 0
	_, err := c.Write(request[:])
	return err
}

func TestS3BucketProxyTLSAndRetry(t *testing.T) {
	for _, scheme := range []string{"http", "https", "socks5"} {
		for _, auth := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/auth=%v", scheme, auth), func(t *testing.T) {
				origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					assert.NotNil(t, r.TLS)
					assert.Equal(t, http.MethodPut, r.Method)
					assert.Empty(t, r.Header.Get("Proxy-Authorization"))
					assert.Contains(t, r.Header.Get("Authorization"), "Credential=synthetic-access/")
					body, err := io.ReadAll(r.Body)
					assert.NoError(t, err)
					assert.Equal(t, "sample", string(body))
					w.Header().Set("ETag", `"stored"`)
				}))
				defer origin.Close()
				proxy, done := s3TestTunnel(t, origin, scheme, auth)
				primary := conv.S3Setting{Enabled: true, Endpoint: origin.URL, Region: "test", Bucket: "primary", AccessKey: "primary", SecretKey: "primary-fixture"}
				primary.AdditionalTargets = []conv.S3TargetSetting{{Enabled: true, Endpoint: origin.URL, Region: "test", Bucket: "secondary", AccessKey: "synthetic-access", SecretKey: "test-secret", Proxy: proxy}}
				require.NoError(t, conv.ValidateS3Setting(primary))
				if auth {
					t.Setenv("CRYPTO_SECRET", "isolated-test-key-material")
					require.NoError(t, primary.ResolveProxyPasswords(conv.S3Setting{}, true))
				}
				destinations := primary.Destinations()
				require.Len(t, destinations, 2)
				require.Empty(t, destinations[0].Proxy.URL)
				dest := destinations[1]
				client, err := newConversationS3HTTPClient(dest)
				require.NoError(t, err)
				defer client.CloseIdleConnections()
				pool := x509.NewCertPool()
				pool.AddCert(origin.Certificate())
				client.Transport.(*http.Transport).TLSClientConfig.RootCAs = pool
				u, err := url.Parse(origin.URL + "/secondary/sample")
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				// A retry clones the transport. It must keep both TLS and proxy settings.
				etag, _, err := (s3TransferState{Attempt: 2, Part: 1, Parts: 1, Total: 6}).put(ctx, client, dest, u, strings.NewReader("sample"), 6, sha256HexString("sample"))
				require.NoError(t, err)
				require.Equal(t, `"stored"`, etag)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("the selected proxy was bypassed")
				}
			})
		}
	}
}

func TestS3SpeedProbeThroughAuthenticatedProxies(t *testing.T) {
	for _, scheme := range []string{"http", "https", "socks5"} {
		t.Run(scheme, func(t *testing.T) {
			var puts, deletes atomic.Int32
			var key atomic.Value
			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.NotNil(t, r.TLS)
				assert.Empty(t, r.Header.Get("Proxy-Authorization"))
				assert.Contains(t, r.Header.Get("Authorization"), "Credential=fixture-access/")
				switch r.Method {
				case http.MethodPut:
					puts.Add(1)
					key.Store(r.URL.Path)
					assert.True(t, strings.HasPrefix(r.URL.Path, "/fixture/connection-test/new-api-s3-speed-"))
					hash := sha256.New()
					n, err := io.Copy(hash, r.Body)
					assert.NoError(t, err)
					assert.EqualValues(t, s3SpeedProbeBytes, n)
					assert.Equal(t, hex.EncodeToString(hash.Sum(nil)), r.Header.Get("X-Amz-Content-Sha256"))
					w.Header().Set("ETag", `"ok"`)
					w.Header().Set("x-amz-version-id", "a+b/2=")
				case http.MethodDelete:
					deletes.Add(1)
					assert.Equal(t, key.Load(), r.URL.Path)
					assert.Equal(t, "a+b/2=", r.URL.Query().Get("versionId"))
					w.WriteHeader(http.StatusNoContent)
				default:
					assert.Fail(t, "unexpected S3 method")
				}
			}))
			defer origin.Close()
			proxy, done := s3TestTunnel(t, origin, scheme, true)
			s := conv.S3Setting{Enabled: true, Endpoint: origin.URL, Region: "test", Bucket: "fixture", AccessKey: "fixture-access", SecretKey: "fixture-secret", Proxy: proxy}
			client, err := newConversationS3HTTPClient(s)
			require.NoError(t, err)
			defer client.CloseIdleConnections()
			// Trust only the local test CA; do not turn off verification.
			pool := x509.NewCertPool()
			pool.AddCert(origin.Certificate())
			client.Transport.(*http.Transport).TLSClientConfig.RootCAs = pool
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			_, result, err := runS3Probe(ctx, client, s, true)
			require.NoError(t, err)
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("proxy did not receive the speed test")
			}
			assert.EqualValues(t, 1, puts.Load())
			assert.EqualValues(t, 1, deletes.Load())
			assert.Equal(t, scheme, result.Route)
			assert.False(t, result.CleanupFailed)
			assert.Positive(t, result.UploadBytesPerSecond)
			assert.EqualValues(t, s3SpeedProbeBytes, result.SizeBytes)
		})
	}
}

func TestS3SpeedProbeRejectsMissingReceipt(t *testing.T) {
	var deleted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "<html>success</html>")
	}))
	defer server.Close()
	s := conv.S3Setting{Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "fixture", AccessKey: "fixture-access", SecretKey: "fixture-secret", Proxy: conv.S3ProxySetting{URL: "   "}}
	result, err := TestConversationS3UploadSpeed(t.Context(), s)
	require.ErrorContains(t, err, "did not confirm")
	assert.Zero(t, result.UploadBytesPerSecond)
	assert.Equal(t, "direct", result.Route)
	assert.True(t, deleted.Load())
}

func TestS3ProxyTransportErrorRedactsHandshakeAndPreservesRetry(t *testing.T) {
	err := &s3ProxyTransportError{cause: fmt.Errorf("arbitrary proxy echo: %w", io.ErrUnexpectedEOF)}
	assert.NotContains(t, err.Error(), "arbitrary proxy echo")
	assert.True(t, retryableS3PartError(err))
}

func TestS3ProxyFailureNeverUsesPlaintextOrDirectFallback(t *testing.T) {
	var connected, received atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { received.Add(1) }))
	defer target.Close()
	previous := common.TLSInsecureSkipVerify
	common.TLSInsecureSkipVerify = true
	t.Cleanup(func() { common.TLSInsecureSkipVerify = previous })
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connected.Add(1)
		assert.Equal(t, http.MethodConnect, r.Method)
		assert.Empty(t, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	defer denied.Close()
	s := conv.S3Setting{Enabled: true, Endpoint: target.URL, Region: "test", Bucket: "fixture", AccessKey: "test-access", SecretKey: "test-secret", Proxy: conv.S3ProxySetting{URL: denied.URL, Username: "test-user", Password: "test-password"}}
	_, err := TestConversationS3UploadSpeed(t.Context(), s)
	require.ErrorContains(t, err, "407")
	assert.NotContains(t, err.Error(), s.Proxy.Password)
	assert.NotContains(t, err.Error(), s.SecretKey)
	assert.EqualValues(t, 1, connected.Load())
	unsafe := s
	unsafe.Endpoint = strings.Replace(target.URL, "https://", "http://", 1)
	_, err = TestConversationS3Connection(t.Context(), unsafe)
	require.ErrorContains(t, err, "HTTPS")
	assert.EqualValues(t, 1, connected.Load())
	s.Proxy, _ = s3TestTunnel(t, target, "http", false)
	_, err = TestConversationS3Connection(t.Context(), s)
	require.ErrorContains(t, err, "TLS verification failed", "proxied TLS must reject an untrusted certificate even if the global bypass is on")
	s.Proxy, _ = s3TestTunnel(t, target, "https", true)
	_, err = TestConversationS3Connection(t.Context(), s)
	require.ErrorContains(t, err, "TLS verification failed", "the HTTPS proxy certificate must be verified before sending any authentication")
	assert.Zero(t, received.Load())
}

func TestS3SpeedProbeDirectCleansOnlyAcknowledgedVersion(t *testing.T) {
	for _, status := range []int{200, 403, 500} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var puts, deletes atomic.Int32
			var key atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Empty(t, r.Header.Get("Proxy-Authorization"))
				assert.NotEmpty(t, r.Header.Get("Authorization"))
				switch r.Method {
				case http.MethodPut:
					puts.Add(1)
					assert.True(t, strings.HasPrefix(r.URL.Path, "/fixture/prefix/connection-test/new-api-s3-speed-"))
					key.Store(r.URL.Path)
					hash := sha256.New()
					n, err := io.Copy(hash, r.Body)
					assert.NoError(t, err)
					assert.EqualValues(t, 1<<20, n)
					assert.Equal(t, hex.EncodeToString(hash.Sum(nil)), r.Header.Get("X-Amz-Content-Sha256"))
					if status == 500 {
						http.Error(w, "must-not-echo-secret", 500)
						return
					}
					w.Header().Set("x-amz-version-id", "a+b/2=")
					w.Header().Set("ETag", `"ok"`)
				case http.MethodDelete:
					deletes.Add(1)
					assert.Equal(t, key.Load(), r.URL.Path)
					assert.Equal(t, "a+b/2=", r.URL.Query().Get("versionId"))
					if status == 403 {
						http.Error(w, "must-not-echo-secret", 403)
						return
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					assert.Fail(t, "unexpected method")
				}
			}))
			defer server.Close()
			s := conv.S3Setting{Enabled: true, Endpoint: server.URL, Region: "test", Bucket: "fixture", Prefix: "prefix", AccessKey: "test-access", SecretKey: "test-secret"}
			speed, err := TestConversationS3UploadSpeed(t.Context(), s)
			require.EqualValues(t, 1, puts.Load())
			if status == 500 {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "must-not-echo")
				assert.Zero(t, deletes.Load())
				assert.Zero(t, speed.UploadBytesPerSecond)
				return
			}
			require.NoError(t, err)
			assert.EqualValues(t, 1, deletes.Load())
			assert.Equal(t, "direct", speed.Route)
			assert.Positive(t, speed.UploadBytesPerSecond)
			assert.Positive(t, speed.ElapsedMS)
			assert.EqualValues(t, 1<<20, speed.SizeBytes)
			assert.Equal(t, status == 403, speed.CleanupFailed)
		})
	}
}

func TestS3BlankProxyDoesNotInheritEnvironment(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	client, err := newConversationS3HTTPClient(conv.S3Setting{})
	require.NoError(t, err)
	defer client.CloseIdleConnections()
	transport := client.Transport.(*http.Transport)
	if transport.Proxy != nil {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://test.invalid/", nil)
		require.NoError(t, err)
		proxy, err := transport.Proxy(req)
		require.NoError(t, err)
		assert.Nil(t, proxy)
	}
}
