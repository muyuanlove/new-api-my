package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
)

// A 1 MiB sample fits a typical 60-second reverse proxy timeout even on a
// 20 KiB/s route. Both comparison buttons use exactly the same payload size.
const s3SpeedProbeBytes = 1 << 20

// Keep test traffic out of the export queues. Limit memory and concurrent
// bandwidth use even when the general user rate limiter is disabled.
var s3SpeedProbeSlots = make(chan struct{}, 2)

type ConversationS3UploadSpeed struct {
	Route                string `json:"route"`
	SizeBytes            int64  `json:"size_bytes"`
	ElapsedMS            int64  `json:"elapsed_ms"`
	UploadBytesPerSecond int64  `json:"upload_bytes_per_second"`
	CleanupFailed        bool   `json:"cleanup_failed"`
}

func TestConversationS3Connection(ctx context.Context, setting conversation_log_setting.S3Setting) (ConversationS3ConnectionTestResult, error) {
	result, _, err := testConversationS3Upload(ctx, setting, false)
	return result, err
}

func TestConversationS3UploadSpeed(ctx context.Context, setting conversation_log_setting.S3Setting) (ConversationS3UploadSpeed, error) {
	select {
	case s3SpeedProbeSlots <- struct{}{}:
		defer func() { <-s3SpeedProbeSlots }()
	default:
		return ConversationS3UploadSpeed{}, errors.New("An S3 upload speed test is already running. Try again later")
	}
	_, speed, err := testConversationS3Upload(ctx, setting, true)
	return speed, err
}

func testConversationS3Upload(ctx context.Context, setting conversation_log_setting.S3Setting, speedTest bool) (ConversationS3ConnectionTestResult, ConversationS3UploadSpeed, error) {
	setting = normalizeConversationS3Setting(setting)
	if err := validateConversationS3Setting(setting); err != nil {
		return ConversationS3ConnectionTestResult{}, ConversationS3UploadSpeed{}, err
	}
	client, err := newConversationS3HTTPClient(setting)
	if err != nil {
		return ConversationS3ConnectionTestResult{}, ConversationS3UploadSpeed{}, err
	}
	defer client.CloseIdleConnections()

	return runS3Probe(ctx, client, setting, speedTest)
}

func runS3Probe(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, speedTest bool) (ConversationS3ConnectionTestResult, ConversationS3UploadSpeed, error) {
	result := ConversationS3ConnectionTestResult{Endpoint: setting.Endpoint, Region: setting.Region, Bucket: setting.Bucket}
	speed := ConversationS3UploadSpeed{Route: "direct"}
	if setting.Proxy.URL != "" {
		proxy, err := url.Parse(setting.Proxy.URL)
		if err != nil {
			return result, speed, errors.New("Invalid S3 proxy")
		}
		speed.Route = proxy.Scheme
	}
	endpoint, err := normalizeS3Endpoint(setting.Endpoint)
	if err != nil {
		return result, speed, err
	}
	timeout := 20 * time.Second
	name := "new-api-s3-test-" + rand.Text() + ".txt"
	payload := []byte("new-api conversation log s3 connection test\n")
	if speedTest {
		timeout = 90 * time.Second
		name = "new-api-s3-speed-" + rand.Text() + ".bin"
		payload = make([]byte, s3SpeedProbeBytes)
		rand.Read(payload)
	}
	result.ObjectKey = buildS3ObjectKey(setting.Prefix, "connection-test", name)
	sum := sha256.Sum256(payload)
	hash := hex.EncodeToString(sum[:])
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var lastErr error
	for _, pathStyle := range s3UploadAddressingStyles(setting) {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		reqURL := buildS3ObjectURL(endpoint, setting.Bucket, result.ObjectKey, pathStyle)
		receipt, err := uploadS3Probe(ctx, client, setting, reqURL, payload, hash)
		if err != nil {
			lastErr = err
			continue
		}
		result.AddressingStyle = s3AddressingStyleName(pathStyle)
		result.ETag = redactS3UploadError(receipt.etag, setting)
		if receipt.cleanupFailed {
			result.CleanupError = "Test object cleanup failed"
			speed.CleanupFailed = true
		}
		// Do not report a fast "upload" for a 200 HTML login page or
		// another response missing the PutObject receipt.
		if speedTest && receipt.etag == "" {
			return result, speed, errors.New("S3 did not confirm the test upload")
		}
		speed.SizeBytes = int64(len(payload))
		speed.ElapsedMS = max(1, receipt.elapsed.Milliseconds())
		speed.UploadBytesPerSecond = int64(float64(len(payload)) / max(receipt.elapsed.Seconds(), 1e-9))
		return result, speed, nil
	}
	if errors.Is(lastErr, context.DeadlineExceeded) {
		return result, speed, errors.New("S3 upload test timed out")
	}
	// A proxy or storage provider may echo credentials in arbitrary error text.
	if proxyErr, ok := errors.AsType[*s3ProxyTransportError](lastErr); ok {
		return result, speed, proxyErr
	}
	if httpErr, ok := errors.AsType[*s3HTTPError](lastErr); ok {
		return result, speed, fmt.Errorf("S3 upload test failed (HTTP %d)", httpErr.status)
	}
	return result, speed, errors.New("S3 upload test failed. Check the endpoint, proxy and credentials")
}

type s3ProbeReceipt struct {
	elapsed       time.Duration
	etag          string
	cleanupFailed bool
}

// Time only a successful PUT to S3, not local random generation, hashing, or
// cleanup. Delete the exact version, not a delete marker, on versioned buckets.
func uploadS3Probe(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, reqURL *url.URL, payload []byte, hash string) (s3ProbeReceipt, error) {
	start := time.Now()
	resp, err := sendS3Request(ctx, client, http.MethodPut, reqURL, bytes.NewReader(payload), int64(len(payload)), hash, setting)
	if err != nil {
		return s3ProbeReceipt{}, err
	}
	elapsed := time.Since(start)
	resp.Body.Close()
	etag := strings.TrimSpace(strings.Trim(resp.Header.Get("ETag"), "\""))
	delURL := *reqURL
	if version := resp.Header.Get("x-amz-version-id"); version != "" {
		delURL.RawQuery = url.Values{"versionId": {version}}.Encode()
	}
	// Once acknowledged, always attempt cleanup, even after the browser leaves.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	deleted, cleanupErr := sendS3Request(cleanupCtx, client, http.MethodDelete, &delURL, http.NoBody, 0, s3EmptyPayloadHash, setting)
	if cleanupErr == nil {
		deleted.Body.Close()
	}
	return s3ProbeReceipt{elapsed: elapsed, etag: etag, cleanupFailed: cleanupErr != nil}, nil
}
