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
}

func validateConversationS3Destinations(setting conversation_log_setting.S3Setting) error {
	if !setting.Enabled {
		return fmt.Errorf("s3 upload requested but S3 is not enabled")
	}
	return conversation_log_setting.ValidateS3Setting(setting)
}

func newConversationExportS3Fanout(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting) (*conversationExportS3Fanout, error) {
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
	concurrency := setting.UploadConcurrency
	if concurrency == 0 {
		concurrency = 4
	}
	// One budget for the entire job, not one budget per destination.
	limiter := make(chan struct{}, concurrency)
	uploadStarted := time.Now()
	for _, destination := range setting.Destinations() {
		if err := ctx.Err(); err != nil {
			fanout.CancelAndWait()
			return nil, err
		}
		pipeline, err := newConversationExportS3ShardUploadPipeline(ctx, job, destination, uploadStarted, limiter)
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
