package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
)

type conversationExportS3Uploader interface {
	SubmitShard(context.Context, TopManifestShard) error
	Wait(context.Context) error
	CancelAndWait()
	Err() error
}

// Each destination owns its existing ordered rotation/upload pipeline. Only
// user/job cancellation crosses destination boundaries. Destination failures
// are retained until Wait, so compression and healthy destinations can finish.
type conversationExportS3Fanout struct {
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	pipelines []*conversationExportS3ShardUploadPipeline
	failures  []error
	batch     *s3UploadBatch
}

func validateConversationS3Destinations(setting conversation_log_setting.S3Setting) error {
	if !setting.Enabled {
		return fmt.Errorf("s3 upload requested but S3 is not enabled")
	}
	return conversation_log_setting.ValidateS3Setting(setting)
}

// Each destination has reserved slots: a slow bucket cannot consume the
// slots of any other bucket. Freeze membership, not the configured limit.
type s3UploadBatch struct {
	currentLimit func() int
	perTargetCap int
	jobID        string

	mu     sync.Mutex
	active map[int]string
}

func (b *s3UploadBatch) limit() int {
	return min(max(1, b.currentLimit()), b.perTargetCap)
}

// Serialize summary changes per job. Only uploads with a real upload log
// participate; when a fast target finishes, show the remaining active file.
func (b *s3UploadBatch) update(id int, detail string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if detail == "" {
		delete(b.active, id)
	} else {
		b.active[id] = detail
	}
	b.publishLocked()
}

func (b *s3UploadBatch) publishLocked() {
	var detail string
	switch len(b.active) {
	case 0:
		detail = "waiting for S3 uploads to finish"
	case 1:
		for _, current := range b.active {
			detail = current
		}
	default:
		detail = fmt.Sprintf("uploading %d S3 files", len(b.active))
	}
	updateJobProgress(b.jobID, map[string]any{"progress": fmt.Sprintf("%.255s", detail)})
}

func newConversationExportS3Fanout(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting, currentLimit func() int) (*conversationExportS3Fanout, error) {
	if job == nil {
		return nil, fmt.Errorf("missing export job")
	}
	if err := validateConversationS3Destinations(setting); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	fanout := &conversationExportS3Fanout{ctx: ctx, cancel: cancel}
	destinations := setting.Destinations()
	_, maxUploads := conversation_log_setting.S3UploadConcurrencyBounds()
	batch := &s3UploadBatch{
		currentLimit: currentLimit,
		jobID:        job.JobId,
		perTargetCap: maxUploads / max(1, len(destinations)),
		active:       make(map[int]string),
	}
	fanout.batch = batch
	uploadStarted := time.Now()
	for _, destination := range destinations {
		if err := ctx.Err(); err != nil {
			fanout.CancelAndWait()
			return nil, err
		}
		pipeline, err := newConversationExportS3ShardUploadPipeline(ctx, job, destination, uploadStarted, batch)
		if err != nil {
			fanout.failures = append(fanout.failures, fmt.Errorf("s3 destination %s: %w", destination.Bucket, err))
			continue
		}
		fanout.pipelines = append(fanout.pipelines, pipeline)
	}
	return fanout, nil
}

func (f *conversationExportS3Fanout) SubmitShard(ctx context.Context, shard TopManifestShard) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ctx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, pipeline := range f.pipelines {
		if pipeline == nil {
			continue
		}
		if err := pipeline.SubmitShard(ctx, shard); err != nil {
			pipeline.CancelAndWait()
			f.failures = append(f.failures, fmt.Errorf("s3 destination %s: %w", pipeline.planner.setting.Bucket, err))
			f.pipelines[i] = nil
		}
	}
	return f.ctx.Err()
}

func (f *conversationExportS3Fanout) Wait(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Manifest finalization may have overwritten the active file summary.
	f.batch.mu.Lock()
	f.batch.publishLocked()
	f.batch.mu.Unlock()
	for i, pipeline := range f.pipelines {
		if pipeline == nil {
			continue
		}
		if err := pipeline.Wait(ctx); err != nil {
			f.failures = append(f.failures, fmt.Errorf("s3 destination %s: %w", pipeline.planner.setting.Bucket, err))
		}
		pipeline.CancelAndWait()
		f.pipelines[i] = nil
	}
	return errors.Join(append(f.failures, f.ctx.Err(), ctx.Err())...)
}

func (f *conversationExportS3Fanout) CancelAndWait() {
	// Cancel before locking: Submit may be blocked on a full destination queue.
	f.cancel()
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, pipeline := range f.pipelines {
		if pipeline != nil {
			pipeline.CancelAndWait()
			f.pipelines[i] = nil
		}
	}
}

// Upload errors must not abort compression or other destinations prematurely.
func (f *conversationExportS3Fanout) Err() error { return f.ctx.Err() }
