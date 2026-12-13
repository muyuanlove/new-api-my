package service

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type multipartTestTransport func(*http.Request) (*http.Response, error)

func (f multipartTestTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestS3MultipartDefaultSizing(t *testing.T) {
	const size = 32 << 20
	file := filepath.Join(t.TempDir(), "shard")
	require.NoError(t, os.WriteFile(file, nil, 0600))
	setting := conversation_log_setting.S3Setting{Endpoint: "https://s3.example.test", Bucket: "bucket"}
	for _, tc := range []struct {
		length int64
		parts  []string
		sizes  []int64
	}{
		{size, []string{""}, []int64{size}},
		{size + 1, []string{"1", "2"}, []int64{size, 1}},
	} {
		require.NoError(t, os.Truncate(file, tc.length))
		var parts []string
		var sizes []int64
		client := &http.Client{Transport: multipartTestTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Etag": {"ok"}}, Body: http.NoBody}
			switch {
			case req.URL.Query().Has("uploads"):
				resp.Body = io.NopCloser(strings.NewReader("<Result><UploadId>id</UploadId></Result>"))
			case req.Method == http.MethodPut:
				n, err := io.Copy(io.Discard, req.Body)
				require.NoError(t, err)
				require.Equal(t, req.ContentLength, n)
				parts = append(parts, req.URL.Query().Get("partNumber"))
				sizes = append(sizes, n)
			default:
				resp.Body = io.NopCloser(strings.NewReader("<Result><ETag>final</ETag></Result>"))
			}
			return resp, nil
		})}
		_, err := uploadS3ObjectFromFile(t.Context(), client, setting, file, "key", nil)
		require.NoError(t, err)
		assert.Equal(t, tc.parts, parts)
		assert.Equal(t, tc.sizes, sizes)
	}
	assert.EqualValues(t, size, calculateS3MultipartPartSize(10000*size))
	assert.EqualValues(t, 33<<20, calculateS3MultipartPartSize(10000*size+1))
}

func TestS3PartSlowRollingWindowReplaysRange(t *testing.T) {
	const minimum = 120 * (256 << 10)
	const burst = 3 << 20
	const partSize = minimum + burst + 1
	file, err := os.CreateTemp(t.TempDir(), "shard")
	require.NoError(t, err)
	defer file.Close()
	_, err = file.WriteString("xyz")
	require.NoError(t, err)
	require.NoError(t, file.Truncate(1+partSize))
	setting := conversation_log_setting.S3Setting{Endpoint: "https://s3.example.test", Bucket: "bucket"}
	endpoint, err := normalizeS3Endpoint(setting.Endpoint)
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		var attempts int
		client := &http.Client{Transport: multipartTestTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			attempts++
			start := time.Now()
			require.Equal(t, "2", req.URL.Query().Get("partNumber"))
			require.Equal(t, "id", req.URL.Query().Get("uploadId"))
			var prefix [2]byte
			_, err := io.ReadFull(req.Body, prefix[:])
			require.NoError(t, err)
			require.Equal(t, "yz", string(prefix[:]))
			if attempts == 1 {
				// Exactly 256 KiB/s in the first window. After the fast
				// start rolls out, even another 3 MiB is too little for the
				// rolling window, but keeps the lifetime average above it.
				_, err = io.CopyN(io.Discard, req.Body, minimum-3)
				require.NoError(t, err)
				time.Sleep(119 * time.Second)
				_, err = io.CopyN(io.Discard, req.Body, 1)
				require.NoError(t, err)
				time.Sleep(6 * time.Second)
				require.NoError(t, req.Context().Err())
				_, err = io.CopyN(io.Discard, req.Body, burst)
				require.NoError(t, err)
				<-req.Context().Done()
				require.ErrorIs(t, context.Cause(req.Context()), errS3TransferSlow)
				assert.Equal(t, 130*time.Second, time.Since(start))
				return nil, req.Context().Err()
			}
			n, err := io.Copy(io.Discard, req.Body)
			require.NoError(t, err)
			require.EqualValues(t, partSize-2, n)
			return &http.Response{StatusCode: 200, Header: http.Header{"Etag": {"ok"}}, Body: http.NoBody}, nil
		})}
		state := s3TransferState{Part: 2, Parts: 2, Confirmed: 1, Total: 1 + partSize}
		etag, err := uploadS3MultipartPartWithRetry(t.Context(), client, setting, endpoint, "key", "id", state, file, partSize, "hash", false)
		require.NoError(t, err)
		assert.Equal(t, "ok", etag)
		assert.Equal(t, 2, attempts)
	})
}

func TestS3SinglePutSlowRetriesShareAddressingBudget(t *testing.T) {
	file := filepath.Join(t.TempDir(), "shard")
	require.NoError(t, os.WriteFile(file, []byte("abc"), 0600))
	for _, tc := range []struct {
		name             string
		fallback, cancel bool
		attempts         int
		wantErr          error
	}{
		{"recover on same host", false, false, 2, nil},
		{"exhaust after addressing fallback", true, false, 6, errS3TransferSlow},
		{"cancel during backoff", false, true, 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var attempts int
				client := &http.Client{Transport: multipartTestTransport(func(req *http.Request) (*http.Response, error) {
					defer req.Body.Close()
					attempts++
					if tc.fallback && attempts == 1 {
						require.Equal(t, "bucket.s3.example.test", req.URL.Host)
						return &http.Response{StatusCode: 403, Body: http.NoBody}, nil
					}
					if tc.fallback {
						require.Equal(t, "s3.example.test", req.URL.Host)
					} else {
						require.Equal(t, "bucket.s3.example.test", req.URL.Host)
					}
					if tc.wantErr == nil && attempts == 2 {
						body, err := io.ReadAll(req.Body)
						require.NoError(t, err)
						require.Equal(t, "abc", string(body))
						return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
					}
					start := time.Now()
					time.Sleep(110 * time.Second)
					var b [1]byte
					_, err := io.ReadFull(req.Body, b[:])
					require.NoError(t, err)
					require.Equal(t, byte('a'), b[0])
					<-req.Context().Done()
					require.ErrorIs(t, context.Cause(req.Context()), errS3TransferSlow)
					assert.Equal(t, 120*time.Second, time.Since(start))
					if tc.cancel {
						time.AfterFunc(time.Millisecond, cancel)
					}
					return nil, req.Context().Err()
				})}
				setting := conversation_log_setting.S3Setting{Endpoint: "https://s3.example.test", Bucket: "bucket"}
				_, err := uploadS3ObjectFromFile(ctx, client, setting, file, "key", nil)
				assert.ErrorIs(t, err, tc.wantErr)
				assert.Equal(t, tc.attempts, attempts)
			})
		})
	}
}

func TestS3PartRetryIsolatesHTTP2Connection(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, 2, req.ProtoMajor)
		_, err := io.Copy(io.Discard, req.Body)
		assert.NoError(t, err)
		w.Header().Set("ETag", req.RemoteAddr)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	endpoint, err := normalizeS3Endpoint(server.URL)
	require.NoError(t, err)
	setting := conversation_log_setting.S3Setting{Endpoint: server.URL, Bucket: "bucket"}
	var peers []string
	for _, attempt := range []int{1, 2, 1} {
		state := s3TransferState{Part: 1, Parts: 1, Attempt: attempt, Total: 3}
		peer, _, err := state.put(t.Context(), server.Client(), setting, endpoint, strings.NewReader("abc"), 3, sha256HexString("abc"))
		require.NoError(t, err)
		require.NotEmpty(t, peer)
		peers = append(peers, peer)
	}
	assert.NotEqual(t, peers[0], peers[1], "the retry must use a fresh connection")
	assert.Equal(t, peers[0], peers[2], "other uploads retain the shared connection")
}

func TestS3MultipartRetriesOnlyFailedPart(t *testing.T) {
	old := s3MultipartDefaultPartSize
	s3MultipartDefaultPartSize = s3MultipartMinPartSize
	t.Cleanup(func() { s3MultipartDefaultPartSize = old })
	first := strings.Repeat("x", int(s3MultipartMinPartSize))
	tail := "distinct final part"
	file := filepath.Join(t.TempDir(), "shard")
	require.NoError(t, os.WriteFile(file, []byte(first+tail), 0600))
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		failures   int
		wantParts  []string
		wantErr    string
		cancelWait bool
	}{
		{"temporary", 503, "SlowDown", 1, []string{"1", "2", "2"}, "", false},
		{"reset", 0, "", 1, []string{"1", "2", "2"}, "", false},
		{"permanent", 403, "AccessDenied", 1, []string{"1", "2"}, "AccessDenied", false},
		{"fifth retry succeeds", 503, "SlowDown", 5, []string{"1", "2", "2", "2", "2", "2", "2"}, "", false},
		{"exhausted", 503, "SlowDown", 6, []string{"1", "2", "2", "2", "2", "2", "2"}, "attempt 6", false},
		{"cancel backoff", 429, "SlowDown", 1, []string{"1", "2"}, "context canceled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var partTrace []string
				var progress []int
				var initCount, abortCount, completeCount, failures int
				client := &http.Client{Transport: multipartTestTransport(func(req *http.Request) (*http.Response, error) {
					require.Equal(t, "bucket.s3.example.test", req.URL.Host)
					require.Equal(t, "/shard", req.URL.Path)
					q := req.URL.Query()
					resp := &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}
					if q.Has("uploads") {
						require.Equal(t, http.MethodPost, req.Method)
						initCount++
						resp.Body = io.NopCloser(strings.NewReader("<Result><UploadId>original</UploadId></Result>"))
						return resp, nil
					}
					require.Equal(t, "original", q.Get("uploadId"))
					switch req.Method {
					case http.MethodPut:
						num := q.Get("partNumber")
						partTrace = append(partTrace, num)
						body, err := io.ReadAll(req.Body)
						require.NoError(t, err)
						want := first
						if num == "2" {
							want = tail
						}
						require.True(t, bytes.Equal([]byte(want), body), "retry must replay the same byte range")
						require.Equal(t, sha256HexString(want), req.Header.Get("x-amz-content-sha256"))
						if num == "2" && failures < tc.failures {
							failures++
							if tc.cancelWait {
								time.AfterFunc(time.Millisecond, cancel)
							}
							if tc.status == 0 {
								return nil, syscall.ECONNRESET
							}
							resp.StatusCode = tc.status
							resp.Body = io.NopCloser(strings.NewReader(tc.body))
						} else {
							resp.Header.Set("ETag", "etag-"+num)
						}
					case http.MethodPost:
						completeCount++
						var parts s3CompleteMultipartUpload
						require.NoError(t, xml.NewDecoder(req.Body).Decode(&parts))
						require.Equal(t, []s3CompletedPart{{PartNumber: 1, ETag: "etag-1"}, {PartNumber: 2, ETag: "etag-2"}}, parts.Parts)
						resp.Body = io.NopCloser(strings.NewReader("<Result><ETag>final</ETag></Result>"))
					case http.MethodDelete:
						abortCount++
					default:
						t.Fatalf("unexpected method %s", req.Method)
					}
					return resp, nil
				})}
				result, err := uploadS3ObjectMultipart(ctx, client, conversation_log_setting.S3Setting{Endpoint: "https://s3.example.test", Region: "test", Bucket: "bucket"}, file, "shard", int64(len(first)+len(tail)), func(_, _ int64, n, _ int) { progress = append(progress, n) })
				require.Equal(t, 1, initCount)
				require.Equal(t, tc.wantParts, partTrace)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.Equal(t, 1, abortCount)
					require.Zero(t, completeCount)
					require.Equal(t, []int{1}, progress)
				} else {
					require.NoError(t, err)
					require.Zero(t, abortCount)
					require.Equal(t, 1, completeCount)
					require.Equal(t, []int{1, 2}, progress)
					require.Equal(t, sha256HexString(first+tail), result.ContentSHA256)
				}
			})
		})
	}
}

func TestS3PartTransferWatchdogAndResponseWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events []s3TransferState
		ctx := withS3TransferObserver(t.Context(), func(s s3TransferState) { events = append(events, s) })
		var attempts int
		client := &http.Client{Transport: multipartTestTransport(func(req *http.Request) (*http.Response, error) {
			attempts++
			defer req.Body.Close()
			require.Equal(t, "2", req.URL.Query().Get("partNumber"))
			if attempts == 1 {
				// Consume the entire body within the rate window, then
				// stall on the final socket flush, before WroteRequest.
				for range 2 {
					time.Sleep(55 * time.Second)
					require.NoError(t, req.Context().Err())
					var b [1]byte
					_, err := io.ReadFull(req.Body, b[:])
					require.NoError(t, err)
				}
				start := time.Now()
				<-req.Context().Done()
				assert.ErrorIs(t, context.Cause(req.Context()), errS3TransferStalled)
				assert.Equal(t, 2*time.Minute, time.Since(start))
				return nil, req.Context().Err()
			}
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.Equal(t, "yz", string(body))
			time.Sleep(time.Minute) // Final byte was read before the request finished writing.
			written := time.Now()
			httptrace.ContextClientTrace(req.Context()).WroteRequest(httptrace.WroteRequestInfo{})
			if attempts == 2 {
				<-req.Context().Done()
				assert.ErrorIs(t, context.Cause(req.Context()), errS3ResponseTimeout)
				assert.Equal(t, 2*time.Minute, time.Since(written))
				return nil, req.Context().Err()
			}
			// A transport's response-header timeout is independent of send idleness.
			time.Sleep(110 * time.Second)
			require.NoError(t, req.Context().Err())
			return &http.Response{StatusCode: 200, Header: http.Header{"Etag": {"ok"}}, Body: http.NoBody}, nil
		})}
		setting := conversation_log_setting.S3Setting{Endpoint: "https://s3.example.test", Bucket: "bucket"}
		endpoint, err := normalizeS3Endpoint(setting.Endpoint)
		require.NoError(t, err)
		state := s3TransferState{Part: 2, Parts: 2, Confirmed: 1, Total: 3}
		etag, err := uploadS3MultipartPartWithRetry(ctx, client, setting, endpoint, "key", "id", state, strings.NewReader("xyz"), 2, sha256HexString("yz"), false)
		require.NoError(t, err)
		require.Equal(t, "ok", etag)
		require.Equal(t, 3, attempts)
		var transitions []string
		var waiting int
		var partial bool
		for i, event := range events {
			assert.Equal(t, 2, event.Part)
			assert.Equal(t, 2, event.Parts)
			assert.EqualValues(t, 1, event.Confirmed)
			assert.EqualValues(t, 3, event.Total)
			if i == 0 || event.Phase != events[i-1].Phase {
				transitions = append(transitions, event.Phase)
				if event.Phase == "sending" {
					assert.Zero(t, event.Sent)
				}
			}
			switch event.Phase {
			case "sending":
				partial = partial || event.Sent == 1
			case "waiting_response":
				waiting++
				assert.GreaterOrEqual(t, event.Attempt, 2)
				assert.EqualValues(t, 2, event.Sent)
				if i > 0 && events[i-1].Phase == event.Phase {
					assert.Equal(t, events[i-1].LastProgress, event.LastProgress)
				}
			case "retrying":
				assert.Less(t, event.Attempt, 3)
				assert.EqualValues(t, 2, event.Sent)
			}
		}
		assert.True(t, partial)
		assert.GreaterOrEqual(t, waiting, 18)
		assert.Equal(t, []string{"sending", "retrying", "sending", "waiting_response", "retrying", "sending", "waiting_response"}, transitions)
	})
}

func TestS3SinglePutStallUsesOnlyAddressingFallback(t *testing.T) {
	file := filepath.Join(t.TempDir(), "shard")
	require.NoError(t, os.WriteFile(file, []byte("abc"), 0600))
	for _, tc := range []struct {
		endpoint  string
		wantHosts []string
	}{
		{"https://s3.example.test", []string{"bucket.s3.example.test", "s3.example.test"}},
		{"http://127.0.0.1", []string{"127.0.0.1"}},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var hosts []string
				client := &http.Client{Transport: multipartTestTransport(func(r *http.Request) (*http.Response, error) {
					defer r.Body.Close()
					hosts = append(hosts, r.URL.Host)
					<-r.Context().Done()
					return nil, r.Context().Err()
				})}
				setting := conversation_log_setting.S3Setting{Endpoint: tc.endpoint, Bucket: "bucket"}
				_, err := uploadS3ObjectFromFile(t.Context(), client, setting, file, "key", nil)
				require.ErrorIs(t, err, errS3TransferStalled)
				assert.Equal(t, tc.wantHosts, hosts)
			})
		})
	}
}
