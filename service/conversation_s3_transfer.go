package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
)

const (
	s3TransferHeartbeat = 10 * time.Second
	s3TransferIdleLimit = 2 * time.Minute
	s3ResponseWaitLimit = 2 * time.Minute
	s3RateWindow        = 2 * time.Minute
	s3MinBytesPerSecond = 256 << 10
	s3MaxPutAttempts    = 1 + 5 // Initial PUT plus five retries.
)

var (
	errS3TransferStalled = errors.New("S3 upload: no request body progress for 2 minutes")
	errS3TransferSlow    = errors.New("S3 upload: request body throughput below 256 KiB/s for 2 minutes")
	errS3ResponseTimeout = errors.New("S3 upload: timed out waiting for response after 2 minutes")
)

type s3TransferState struct {
	Phase                  string
	Part, Parts, Attempt   int
	Sent, Confirmed, Total int64
	LastProgress           time.Time
}

type s3TransferObserverKey struct{}

func withS3TransferObserver(ctx context.Context, observe func(s3TransferState)) context.Context {
	return context.WithValue(ctx, s3TransferObserverKey{}, observe)
}

func (s s3TransferState) publish(ctx context.Context) {
	if observe, _ := ctx.Value(s3TransferObserverKey{}).(func(s3TransferState)); observe != nil {
		observe(s)
	}
}

// Multipart control requests have no file body to monitor. Bound the whole
// acknowledgement, including XML after the headers, and publish its own phase.
func (s s3TransferState) awaitControl(ctx context.Context, call func(context.Context) (string, error)) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, s3ResponseWaitLimit)
	done := make(chan struct{})
	s.publish(ctx)
	go func() {
		defer close(done)
		ticker := time.NewTicker(s3TransferHeartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.publish(ctx)
			}
		}
	}()
	defer func() { cancel(); <-done }()
	return call(ctx)
}

type s3TransferSample struct {
	at   time.Time
	sent int64
}

// A monitor belongs to one HTTP request. Transport reads and trace callbacks
// can race with the response (including an early rejection by S3).
type s3TransferAttempt struct {
	mu               sync.Mutex
	ctx              context.Context
	cancel           context.CancelCauseFunc
	timer            *time.Timer
	state            s3TransferState
	closed           bool
	responseDeadline time.Time
	bodyLength       int64
	samples          [s3RateWindow / s3TransferHeartbeat]s3TransferSample
	nextSample       int
}

// Compare with the sample one window ago, not the lifetime average: a fast
// start must not hide a later slowdown. Use elapsed time for delayed ticks.
func (a *s3TransferAttempt) belowMinimumRate() bool {
	now := time.Now()
	old := a.samples[a.nextSample]
	a.samples[a.nextSample] = s3TransferSample{at: now, sent: a.state.Sent}
	a.nextSample = (a.nextSample + 1) % len(a.samples)
	elapsed := now.Sub(old.at)
	return !old.at.IsZero() && elapsed >= s3RateWindow &&
		float64(a.state.Sent-old.sent) < s3MinBytesPerSecond*elapsed.Seconds()
}

func (a *s3TransferAttempt) heartbeat() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.ctx.Err() != nil {
		return
	}
	remaining := s3TransferIdleLimit - time.Since(a.state.LastProgress)
	timeoutErr := errS3TransferStalled
	if !a.responseDeadline.IsZero() {
		remaining = time.Until(a.responseDeadline)
		timeoutErr = errS3ResponseTimeout
	}
	if remaining <= 0 {
		a.cancel(timeoutErr)
		return
	}
	// Once the body has been consumed only the final socket flush (idle
	// timer) or the acknowledgement (response timer) can still be pending.
	if a.responseDeadline.IsZero() && a.state.Sent < a.bodyLength && a.belowMinimumRate() {
		a.cancel(errS3TransferSlow)
		return
	}
	a.state.publish(a.ctx)
	a.timer.Reset(min(s3TransferHeartbeat, remaining))
}

func (a *s3TransferAttempt) Write(p []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed && len(p) > 0 {
		a.state.Sent += int64(len(p))
		a.state.LastProgress = time.Now()
	}
	return len(p), nil
}

func (a *s3TransferAttempt) wroteRequest(info httptrace.WroteRequestInfo) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// Reading the final byte alone is insufficient: the transport may still
	// be blocked writing. Use its WroteRequest signal for the separate wait.
	if !a.closed && info.Err == nil && a.ctx.Err() == nil && a.state.Phase == "sending" {
		a.responseDeadline = time.Now().Add(s3ResponseWaitLimit)
		a.state.Phase = "waiting_response"
		a.state.publish(a.ctx)
	}
}

// put observes only the actual HTTP body, never the pre-signing hash pass.
// Return the final snapshot so backoff can report the failed attempt's bytes.
func (s s3TransferState) put(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, reqURL *url.URL, body io.Reader, length int64, hash string) (etag string, last s3TransferState, err error) {
	if s.Attempt > 1 {
		// A multiplexed HTTP/2 socket can still be busy with other shards.
		// Isolate this retry without draining or changing their shared pool.
		base := client.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		if transport, ok := base.(*http.Transport); ok {
			isolated := *client
			isolated.Transport = transport.Clone()
			client = &isolated
			defer client.CloseIdleConnections()
		}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	s.Phase, s.LastProgress = "sending", time.Now()
	a := &s3TransferAttempt{ctx: ctx, cancel: cancel, state: s, bodyLength: length}
	a.samples[0] = s3TransferSample{at: s.LastProgress}
	a.nextSample = 1
	s.publish(ctx)
	a.mu.Lock()
	a.timer = time.AfterFunc(s3TransferHeartbeat, a.heartbeat)
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.closed = true
		a.timer.Stop()
		last = a.state
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		cancel(nil)
	}()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: a.wroteRequest})
	body = io.TeeReader(body, a)
	if length == 0 {
		body = http.NoBody
	}
	resp, err := sendS3Request(ctx, client, http.MethodPut, reqURL, body, length, hash, setting)
	if err != nil {
		return "", s, err
	}
	defer resp.Body.Close()
	return resp.Header.Get("ETag"), s, nil
}

func (s s3TransferState) waitForRetry(ctx context.Context, delay time.Duration) error {
	s.Phase = "retrying"
	s.publish(ctx)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	ticker := time.NewTicker(s3TransferHeartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		case <-ticker.C:
			s.publish(ctx)
		}
	}
}
