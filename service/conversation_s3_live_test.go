package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/require"
)

func TestS3LiveSnapshotsAreScopedToActiveUpload(t *testing.T) {
	r := s3LiveUploads{active: make(map[int]S3TransferSnapshot)}
	rows := []*model.ConversationS3UploadLog{{Id: 7, Status: "uploading"}, {Id: 8, Status: "uploading"}}
	observe, release := r.track(7)
	require.Nil(t, r.views(rows)[0].Transfer)
	s := s3TransferState{Phase: "sending", Part: 2, Parts: 3, Attempt: 1, Confirmed: 20, Sent: 8, Total: 60, LastProgress: time.Unix(100, 0)}
	observe(s)
	v := r.views(rows)
	require.EqualValues(t, 100, v[0].Transfer.LastProgress)
	require.Positive(t, v[0].Transfer.Heartbeat)
	require.Nil(t, v[1].Transfer)
	s.Attempt = 2
	s.Sent = 0
	observe(s)
	require.EqualValues(t, 8, v[0].Transfer.Sent, "response snapshots are immutable")
	v = r.views(rows)
	require.EqualValues(t, 0, v[0].Transfer.Sent)
	require.EqualValues(t, 20, v[0].Transfer.Confirmed)
	b, err := common.Marshal(v[0])
	require.NoError(t, err)
	require.Contains(t, string(b), `"transfer":{`)
	require.Contains(t, string(b), `"id":7`)
	rows[0].Status = "failed"
	require.Nil(t, r.views(rows)[0].Transfer)
	release()
	observe(s)
	rows[0].Status = "uploading"
	b, err = common.Marshal(r.views(rows)[0])
	require.NoError(t, err)
	require.NotContains(t, string(b), `"transfer"`)
}

func TestS3LiveUploadViewBeforeAndAfterServerAcknowledgement(t *testing.T) {
	setupRotationTestDB(t)
	job := newRotationTestJob(t.TempDir())
	target := newS3UploadTarget("prefix", job.OutputDirectory, filepath.Join(job.OutputDirectory, "test.gz"))
	require.NoError(t, os.WriteFile(target.LocalPath, []byte("payload"), 0600))
	received, ack := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(ack) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(received)
		<-ack
		w.Header().Set("ETag", `"test"`)
	}))
	defer srv.Close()
	defer release()
	done := make(chan error, 1)
	go func() {
		queue := newConversationS3UploadTaskQueue(context.Background(), job, conversation_log_setting.S3Setting{
			Enabled: true, Endpoint: srv.URL, Region: "test", Bucket: "test", AccessKey: "ak", SecretKey: "sk",
		}, srv.Client(), nil)
		defer queue.CancelAndWait()
		if err := queue.Submit(queue.ctx, conversationS3UploadTask{Target: target, Progress: "uploading test"}); err != nil {
			done <- err
			return
		}
		done <- queue.Wait()
	}()
	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("server never received object")
	}
	logs, _, err := model.ListConversationS3UploadLogs(0, 5, job.JobId)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Eventually(t, func() bool {
		snap := ConversationS3UploadViews(logs)[0].Transfer
		return snap != nil && snap.Phase == "waiting_response" && snap.Sent == 7 && snap.Confirmed == 0
	}, 2*time.Second, 10*time.Millisecond)
	release()
	require.NoError(t, <-done)
	logs, _, err = model.ListConversationS3UploadLogs(0, 5, job.JobId)
	require.NoError(t, err)
	require.Equal(t, "succeeded", logs[0].Status)
	require.Nil(t, ConversationS3UploadViews(logs)[0].Transfer)
}

func TestS3LiveCompletionHeartbeatWhileAwaitingAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events []s3TransferState
		ctx := withS3TransferObserver(t.Context(), func(s s3TransferState) { events = append(events, s) })
		state := s3TransferState{Phase: "completing", Confirmed: 12, Total: 12, LastProgress: time.Now()}
		_, err := state.awaitControl(ctx, func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.GreaterOrEqual(t, len(events), 12)
		for _, event := range events {
			require.Equal(t, state, event)
		}
	})
}

func TestS3LiveUploadSpeedPerHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := s3LiveUploads{active: make(map[int]S3TransferSnapshot)}
		rows := []*model.ConversationS3UploadLog{{Id: 7, Status: "uploading"}}
		observe, release := r.track(7)
		defer release()
		s := s3TransferState{Phase: "sending", Part: 1, Attempt: 1}
		sample := func() *float64 {
			observe(s)
			return r.views(rows)[0].Transfer.UploadBytesPerSecond
		}
		require.Nil(t, sample())
		time.Sleep(10 * time.Second)
		s.Sent = 10240
		require.Equal(t, 1024.0, *sample())
		time.Sleep(15 * time.Second)
		s.Sent += 750
		require.Equal(t, 50.0, *sample())
		time.Sleep(10 * time.Second)
		require.Zero(t, *sample())
		s.Phase = "retrying"
		require.Nil(t, sample())
		s.Phase, s.Sent, s.Attempt = "sending", 0, 2
		require.Nil(t, sample())
		time.Sleep(10 * time.Second)
		s.Sent = 5000
		require.Equal(t, 500.0, *sample())
		s.Phase = "waiting_response"
		require.Nil(t, sample())
		s.Phase, s.Sent, s.Part, s.Attempt = "sending", 0, 2, 1
		require.Nil(t, sample())
	})
}
