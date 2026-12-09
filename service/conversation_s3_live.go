package service

import (
	"sync"
	"time"

	"github.com/QuantumNous/new-api/model"
)

// Live snapshots belong to the process executing the upload. Do not invent a
// heartbeat when serving an old uploading row after a restart or on a replica.
type S3TransferSnapshot struct {
	Phase                string   `json:"phase"`
	Part                 int      `json:"part"`
	Parts                int      `json:"parts"`
	Attempt              int      `json:"attempt"`
	Sent                 int64    `json:"sent"`
	Confirmed            int64    `json:"confirmed"`
	Total                int64    `json:"total"`
	LastProgress         int64    `json:"last_progress"`
	Heartbeat            int64    `json:"heartbeat"`
	UploadBytesPerSecond *float64 `json:"upload_bytes_per_second,omitempty"`
}

type s3LiveUploads struct {
	mu     sync.RWMutex
	active map[int]S3TransferSnapshot
}

var conversationS3Live = s3LiveUploads{active: make(map[int]S3TransferSnapshot)}

func (r *s3LiveUploads) track(id int) (func(s3TransferState), func()) {
	r.mu.Lock()
	r.active[id] = S3TransferSnapshot{}
	r.mu.Unlock()
	// Each registration has its own monotonic clock baseline; unrelated uploads
	// and retry attempts must never contribute bytes to this rate.
	var previousAt time.Time
	return func(s s3TransferState) {
		r.mu.Lock()
		defer r.mu.Unlock()
		previous, active := r.active[id]
		if !active {
			return
		}
		now := time.Now()
		snap := S3TransferSnapshot{
			Phase: s.Phase, Part: s.Part, Parts: s.Parts, Attempt: s.Attempt, Sent: s.Sent,
			Confirmed: s.Confirmed, Total: s.Total, Heartbeat: now.Unix(),
		}
		if !s.LastProgress.IsZero() {
			snap.LastProgress = s.LastProgress.Unix()
		}
		if s.Phase == "sending" && previous.Phase == "sending" && previous.Part == s.Part &&
			previous.Attempt == s.Attempt && s.Sent >= previous.Sent && now.After(previousAt) {
			rate := float64(s.Sent-previous.Sent) / now.Sub(previousAt).Seconds()
			snap.UploadBytesPerSecond = &rate
		}
		previousAt = now
		r.active[id] = snap
	}, func() { r.mu.Lock(); delete(r.active, id); r.mu.Unlock() }
}

type ConversationS3UploadView struct {
	*model.ConversationS3UploadLog
	Transfer *S3TransferSnapshot `json:"transfer,omitempty"`
}

func ConversationS3UploadViews(logs []*model.ConversationS3UploadLog) []ConversationS3UploadView {
	return conversationS3Live.views(logs)
}

func (r *s3LiveUploads) views(logs []*model.ConversationS3UploadLog) []ConversationS3UploadView {
	views := make([]ConversationS3UploadView, len(logs))
	r.mu.RLock()
	defer r.mu.RUnlock()
	for i, log := range logs {
		views[i].ConversationS3UploadLog = log
		if log.Status == model.ConversationS3UploadStatusUploading {
			if snap, ok := r.active[log.Id]; ok && snap.Heartbeat != 0 {
				views[i].Transfer = &snap
			}
		}
	}
	return views
}
