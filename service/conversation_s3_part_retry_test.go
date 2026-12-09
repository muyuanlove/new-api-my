package service

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/require"
)

type multipartTestTransport func(*http.Request) (*http.Response, error)

func (f multipartTestTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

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
