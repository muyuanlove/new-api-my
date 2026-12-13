package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
)

const (
	s3UploadMaxErrorBody       = 512
	s3MultipartMinPartSize     = int64(5) << 20
	s3MultipartMaxParts        = int64(10000)
	s3MultipartCopyBufferBytes = 1 << 20
)

var (
	s3MultipartDefaultPartSize = int64(32) << 20
	s3SinglePutThresholdBytes  = s3MultipartDefaultPartSize
	s3EmptyPayloadHash         = sha256HexString("")
	errS3PartMissingETag       = errors.New("S3 multipart part returned empty ETag")
)

type s3UploadTarget struct {
	LocalPath string
	FileName  string
	ObjectKey string
}

type s3UploadResult struct {
	ContentSHA256 string
	ETag          string
	FileSize      int64
}

type conversationS3UploadTask struct {
	Target   s3UploadTarget
	Progress string
}

type conversationS3UploadTaskQueue struct {
	ctx     context.Context
	cancel  context.CancelFunc
	taskCh  chan conversationS3UploadTask
	closeCh sync.Once
	sendMu  sync.Mutex
	closed  bool
	wg      sync.WaitGroup

	job     *model.ConversationExportJob
	setting conversation_log_setting.S3Setting
	client  *http.Client
	batch   *s3UploadBatch

	errMu    sync.Mutex
	firstErr error
}

type conversationExportS3ShardUploadPipeline struct {
	queue   *conversationS3UploadTaskQueue
	planner *conversationExportS3ShardUploadPlanner

	mu        sync.Mutex
	nextIndex int
	pending   map[int]TopManifestShard
}

type conversationExportS3ShardUploadPlanner struct {
	job     *model.ConversationExportJob
	setting conversation_log_setting.S3Setting
	client  *http.Client

	rotation      bool
	endpointURL   *url.URL
	maxObjects    int
	state         rotationDirState
	ensuredDirs   map[string]struct{}
	completedDirs []rotationDirState
}

type ConversationS3ConnectionTestResult struct {
	Endpoint        string `json:"endpoint"`
	Region          string `json:"region"`
	Bucket          string `json:"bucket"`
	ObjectKey       string `json:"object_key"`
	AddressingStyle string `json:"addressing_style"`
	ETag            string `json:"etag,omitempty"`
	CleanupError    string `json:"cleanup_error,omitempty"`
}

type s3UploadProgress func(uploadedBytes, totalBytes int64, partNumber, totalParts int)

type s3InitiateMultipartUploadResult struct {
	UploadID string `xml:"UploadId"`
}

type s3CompleteMultipartUpload struct {
	XMLName xml.Name          `xml:"CompleteMultipartUpload"`
	Parts   []s3CompletedPart `xml:"Part"`
}

type s3CompletedPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type s3CompleteMultipartUploadResult struct {
	ETag string `xml:"ETag"`
}

func uploadConversationExportArtifactsToS3(ctx context.Context, job *model.ConversationExportJob, _ string, shards []TopManifestShard) error {
	if job == nil {
		return fmt.Errorf("missing export job")
	}
	uploader, err := newConversationExportS3Fanout(ctx, job, conversation_log_setting.GetSetting().S3, conversation_log_setting.CurrentS3UploadConcurrency)
	if err != nil {
		return err
	}
	defer uploader.CancelAndWait()
	for i, shard := range shards {
		// Legacy callers only supplied filenames, not indexes.
		shard.Index = i + 1
		if err := uploader.SubmitShard(ctx, shard); err != nil {
			return err
		}
	}
	return uploader.Wait(ctx)
}

func buildConversationExportS3ShardTargets(prefix string, at time.Time, job *model.ConversationExportJob, shards []TopManifestShard) []s3UploadTarget {
	if job == nil {
		return nil
	}
	prefix = dailyS3ExportPrefix(prefix, false, at)
	targets := make([]s3UploadTarget, 0, len(shards))
	for _, shard := range shards {
		if strings.TrimSpace(shard.File) == "" {
			continue
		}
		localPath := filepath.Join(job.OutputDirectory, shard.File)
		targets = append(targets, newS3UploadTarget(prefix, job.OutputDirectory, localPath))
	}
	return targets
}

func uploadConversationExportS3Tasks(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting, tasks []conversationS3UploadTask) error {
	if len(tasks) == 0 {
		return nil
	}
	client, err := newConversationS3HTTPClient(setting)
	if err != nil {
		return err
	}
	queue := newConversationS3UploadTaskQueue(ctx, job, setting, client, nil)
	for _, task := range tasks {
		if err := queue.Submit(ctx, task); err != nil {
			queue.CancelAndWait()
			return err
		}
	}
	return queue.Wait()
}

func newConversationS3UploadTaskQueue(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting, client *http.Client, batch *s3UploadBatch) *conversationS3UploadTaskQueue {
	if ctx == nil {
		ctx = context.Background()
	}
	if batch == nil {
		// Standalone uploads use their explicit settings, not the job config.
		_, ceiling := conversation_log_setting.S3UploadConcurrencyBounds()
		n := setting.UploadConcurrency
		if n <= 0 {
			n = 4
		}
		batch = &s3UploadBatch{jobID: job.JobId, currentLimit: func() int { return n }, perTargetCap: ceiling, active: make(map[int]string)}
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	queue := &conversationS3UploadTaskQueue{
		ctx:     uploadCtx,
		cancel:  cancel,
		taskCh:  make(chan conversationS3UploadTask),
		batch:   batch,
		job:     job,
		setting: setting,
		client:  client,
	}

	queue.wg.Go(queue.dispatch)
	return queue
}

// Accept metadata even when every slot is busy, so the shared producer
// can keep feeding healthy destinations. Files stay on disk; only active
// tasks open a file or allocate a copy buffer. Drain in-flight writes on
// cancellation before Wait returns or any cleanup may begin.
func (q *conversationS3UploadTaskQueue) dispatch() {
	in := q.taskCh
	var pending []conversationS3UploadTask
	done := make(chan struct{}, q.batch.perTargetCap)
	running := 0
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer q.client.CloseIdleConnections()
	for in != nil || len(pending) > 0 || running > 0 {
		if q.ctx.Err() != nil {
			for range running {
				<-done
			}
			return
		}
		if len(pending) > 0 && running < q.batch.limit() {
			task := pending[0]
			pending[0] = conversationS3UploadTask{}
			pending = pending[1:]
			running++
			go func() {
				defer func() { done <- struct{}{} }()
				if err := q.upload(task); err != nil {
					q.setErr(err)
				}
			}()
			continue
		}
		select {
		case <-q.ctx.Done():
		case task, ok := <-in:
			if ok {
				pending = append(pending, task)
			} else {
				in = nil
			}
		case <-done:
			running--
		case <-ticker.C:
			// A raised limit must also wake a queue blocked behind slow PUTs.
		}
	}
}

func (q *conversationS3UploadTaskQueue) Submit(ctx context.Context, task conversationS3UploadTask) error {
	if q == nil {
		return fmt.Errorf("s3 upload queue is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := q.Err(); err != nil {
		return err
	}
	q.sendMu.Lock()
	defer q.sendMu.Unlock()
	if q.closed {
		return fmt.Errorf("s3 upload queue is closed")
	}
	select {
	case q.taskCh <- task:
		return nil
	case <-q.ctx.Done():
		if err := q.Err(); err != nil {
			return err
		}
		return q.ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *conversationS3UploadTaskQueue) Wait() error {
	if q == nil {
		return nil
	}
	q.closeCh.Do(func() {
		q.sendMu.Lock()
		q.closed = true
		close(q.taskCh)
		q.sendMu.Unlock()
	})
	q.wg.Wait()
	if err := q.Err(); err != nil {
		return err
	}
	return q.ctx.Err()
}

func (q *conversationS3UploadTaskQueue) CancelAndWait() {
	if q == nil {
		return
	}
	q.cancel()
	_ = q.Wait()
}

func (q *conversationS3UploadTaskQueue) Err() error {
	if q == nil {
		return nil
	}
	q.errMu.Lock()
	defer q.errMu.Unlock()
	return q.firstErr
}

func (q *conversationS3UploadTaskQueue) setErr(err error) {
	if q == nil || err == nil {
		return
	}
	q.errMu.Lock()
	if q.firstErr == nil {
		q.firstErr = err
		q.cancel()
	}
	q.errMu.Unlock()
}

func newConversationExportS3ShardUploadPipeline(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting, at time.Time, batch *s3UploadBatch) (*conversationExportS3ShardUploadPipeline, error) {
	if job == nil {
		return nil, fmt.Errorf("missing export job")
	}
	setting = normalizeConversationS3Setting(setting)
	if err := validateConversationS3Setting(setting); err != nil {
		return nil, err
	}
	setting.Prefix = dailyS3ExportPrefix(setting.Prefix, setting.RotationEnabled, at)
	client, err := newConversationS3HTTPClient(setting)
	if err != nil {
		return nil, err
	}
	planner, err := newConversationExportS3ShardUploadPlanner(ctx, job, setting, client)
	if err != nil {
		client.CloseIdleConnections()
		return nil, err
	}
	return &conversationExportS3ShardUploadPipeline{
		queue:     newConversationS3UploadTaskQueue(ctx, job, setting, client, batch),
		planner:   planner,
		nextIndex: 1,
		pending:   make(map[int]TopManifestShard),
	}, nil
}

func (p *conversationExportS3ShardUploadPipeline) SubmitShard(ctx context.Context, shard TopManifestShard) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if shard.Index <= 0 {
		return fmt.Errorf("invalid shard index %d", shard.Index)
	}
	p.pending[shard.Index] = shard
	for {
		next, ok := p.pending[p.nextIndex]
		if !ok {
			return nil
		}
		task, err := p.planner.TaskForShard(ctx, next)
		if err != nil {
			p.queue.CancelAndWait()
			return err
		}
		if err := p.queue.Submit(ctx, task); err != nil {
			p.queue.CancelAndWait()
			return err
		}
		delete(p.pending, p.nextIndex)
		p.nextIndex++
	}
}

func (p *conversationExportS3ShardUploadPipeline) Wait(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if err := p.queue.Wait(); err != nil {
		return err
	}
	return p.planner.Finish(ctx)
}

func (p *conversationExportS3ShardUploadPipeline) CancelAndWait() {
	if p == nil {
		return
	}
	p.queue.CancelAndWait()
}

func (p *conversationExportS3ShardUploadPipeline) Err() error {
	if p == nil {
		return nil
	}
	return p.queue.Err()
}

func newConversationExportS3ShardUploadPlanner(ctx context.Context, job *model.ConversationExportJob, setting conversation_log_setting.S3Setting, client *http.Client) (*conversationExportS3ShardUploadPlanner, error) {
	planner := &conversationExportS3ShardUploadPlanner{
		job:     job,
		setting: setting,
		client:  client,
	}
	if !setting.RotationEnabled {
		return planner, nil
	}
	maxObjects := setting.RotationMaxObjects
	if maxObjects <= 0 {
		min, _ := conversation_log_setting.RotationMaxObjectsBounds()
		maxObjects = min
	}
	endpointURL, err := normalizeS3Endpoint(setting.Endpoint)
	if err != nil {
		return nil, err
	}
	state, err := scanActiveRotationDir(ctx, client, setting, endpointURL, maxObjects)
	if err != nil {
		return nil, fmt.Errorf("scan rotation directory: %s", redactS3UploadError(err.Error(), setting))
	}
	planner.rotation = true
	planner.endpointURL = endpointURL
	planner.maxObjects = maxObjects
	planner.state = state
	planner.ensuredDirs = make(map[string]struct{})
	return planner, nil
}

func (p *conversationExportS3ShardUploadPlanner) TaskForShard(ctx context.Context, shard TopManifestShard) (conversationS3UploadTask, error) {
	if p == nil || p.job == nil {
		return conversationS3UploadTask{}, fmt.Errorf("missing s3 upload planner")
	}
	if strings.TrimSpace(shard.File) == "" {
		return conversationS3UploadTask{}, fmt.Errorf("missing shard file")
	}
	localPath := filepath.Join(p.job.OutputDirectory, shard.File)
	if !p.rotation {
		target := newS3UploadTarget(p.setting.Prefix, p.job.OutputDirectory, localPath)
		return conversationS3UploadTask{
			Target:   target,
			Progress: fmt.Sprintf("uploading S3 shard %d: %s", shard.Index, target.FileName),
		}, nil
	}
	if p.state.objectCount >= p.maxObjects {
		p.completedDirs = append(p.completedDirs, p.state)
		p.state = nextRotationDir(p.state)
	}
	if _, ok := p.ensuredDirs[p.state.dirName]; !ok {
		if err := ensureRotationDirMarker(ctx, p.client, p.setting, p.endpointURL, p.state.dirName); err != nil {
			return conversationS3UploadTask{}, fmt.Errorf("ensure rotation dir %s: %s", p.state.dirName, redactS3UploadError(err.Error(), p.setting))
		}
		p.ensuredDirs[p.state.dirName] = struct{}{}
	}
	target := s3UploadTarget{
		LocalPath: localPath,
		FileName:  shard.File,
		ObjectKey: buildRotationObjectKey("", p.state.dirName, shard.File),
	}
	task := conversationS3UploadTask{
		Target:   target,
		Progress: fmt.Sprintf("uploading S3 shard %d to %s: %s", shard.Index, p.state.dirName, shard.File),
	}
	p.state.objectCount++
	if p.state.objectCount >= p.maxObjects {
		p.completedDirs = append(p.completedDirs, p.state)
		p.state = nextRotationDir(p.state)
	}
	return task, nil
}

func (p *conversationExportS3ShardUploadPlanner) Finish(ctx context.Context) error {
	if p == nil || !p.rotation {
		return nil
	}
	for _, completed := range p.completedDirs {
		if err := finalizeRotationDir(ctx, p.client, p.setting, p.endpointURL, completed, p.maxObjects); err != nil {
			return fmt.Errorf("finalize rotation dir %s: %s", completed.dirName, redactS3UploadError(err.Error(), p.setting))
		}
	}
	if len(p.completedDirs) > 0 && p.state.objectCount == 0 {
		if err := ensureRotationDirMarker(ctx, p.client, p.setting, p.endpointURL, p.state.dirName); err != nil {
			return fmt.Errorf("ensure next rotation dir %s: %s", p.state.dirName, redactS3UploadError(err.Error(), p.setting))
		}
	}
	return nil
}

func validateConversationS3Setting(setting conversation_log_setting.S3Setting) error {
	setting = normalizeConversationS3Setting(setting)
	if !setting.Enabled {
		return fmt.Errorf("s3 upload requested but S3 is not enabled")
	}
	setting.AdditionalTargets = nil
	return conversation_log_setting.ValidateS3Setting(setting)
}

func s3AddressingStyleName(pathStyle bool) string {
	if pathStyle {
		return "path"
	}
	return "virtual_hosted"
}

func normalizeConversationS3Setting(setting conversation_log_setting.S3Setting) conversation_log_setting.S3Setting {
	setting.Endpoint = strings.TrimSpace(setting.Endpoint)
	setting.Proxy.URL = strings.TrimSpace(setting.Proxy.URL)
	setting.Region = strings.TrimSpace(setting.Region)
	setting.Bucket = strings.TrimSpace(setting.Bucket)
	setting.AccessKey = strings.TrimSpace(setting.AccessKey)
	setting.SecretKey = strings.TrimSpace(setting.SecretKey)
	setting.Prefix = strings.TrimSpace(setting.Prefix)
	return setting
}

var s3ExportTimeZone = time.FixedZone("UTC+8", 8*60*60)

// Keep every shard, replica and rotation marker for one upload in the same
// Beijing calendar day, regardless of the host timezone or source log dates.
func dailyS3ExportPrefix(prefix string, rotation bool, at time.Time) string {
	day := at.In(s3ExportTimeZone).Format("20060102")
	if rotation {
		// Keep all numbered siblings and completion markers inside the day.
		return buildS3ObjectKey(prefix, day, "part")
	}
	return buildS3ObjectKey(prefix, day, "")
}

func newS3UploadTarget(prefix, outputDir, localPath string) s3UploadTarget {
	fileName := filepath.Base(localPath)
	dirName := filepath.Base(outputDir)
	return s3UploadTarget{
		LocalPath: localPath,
		FileName:  fileName,
		ObjectKey: buildS3ObjectKey(prefix, dirName, fileName),
	}
}

func buildS3ObjectKey(prefix, dirName, fileName string) string {
	parts := make([]string, 0, 3)
	if trimmed := strings.Trim(strings.TrimSpace(prefix), "/"); trimmed != "" {
		parts = append(parts, trimmed)
	}
	if trimmed := strings.Trim(strings.TrimSpace(dirName), "/"); trimmed != "" {
		parts = append(parts, trimmed)
	}
	if trimmed := strings.Trim(strings.TrimSpace(fileName), "/"); trimmed != "" {
		parts = append(parts, trimmed)
	}
	if len(parts) == 0 {
		return ""
	}
	return path.Join(parts...)
}

func (q *conversationS3UploadTaskQueue) upload(task conversationS3UploadTask) error {
	ctx, client, job, setting, target := q.ctx, q.client, q.job, q.setting, task.Target
	if err := ctx.Err(); err != nil {
		return err
	}
	setting = normalizeConversationS3Setting(setting)
	now := common.GetTimestamp()
	info, err := os.Stat(target.LocalPath)
	if err != nil {
		return fmt.Errorf("stat S3 upload file %s: %w", target.FileName, err)
	}
	log := &model.ConversationS3UploadLog{
		CreatedAt: now,
		UpdatedAt: now,
		StartedAt: now,
		JobId:     job.JobId,
		Status:    model.ConversationS3UploadStatusUploading,
		Trigger:   job.Trigger,
		Endpoint:  strings.TrimSpace(setting.Endpoint),
		Region:    strings.TrimSpace(setting.Region),
		Bucket:    strings.TrimSpace(setting.Bucket),
		ObjectKey: target.ObjectKey,
		FilePath:  target.LocalPath,
		FileName:  target.FileName,
		FileSize:  info.Size(),
	}
	if err := model.CreateConversationS3UploadLog(log); err != nil {
		return fmt.Errorf("create S3 upload log: %w", err)
	}

	q.batch.update(log.Id, fmt.Sprintf("%s [%s]", task.Progress, setting.Bucket))
	defer q.batch.update(log.Id, "")
	progress := func(uploadedBytes, totalBytes int64, partNumber, totalParts int) {
		if totalParts <= 1 || totalBytes <= 0 {
			return
		}
		pct := float64(uploadedBytes) / float64(totalBytes) * 100
		if pct > 100 {
			pct = 100
		}
		q.batch.update(log.Id, fmt.Sprintf("uploading S3 object %s part %d/%d (%.1f%%) [%s]", target.FileName, partNumber, totalParts, pct, setting.Bucket))
	}
	observe, release := conversationS3Live.track(log.Id)
	defer release()
	ctx = withS3TransferObserver(ctx, observe)
	result, err := uploadS3ObjectFromFile(ctx, client, setting, target.LocalPath, target.ObjectKey, progress)
	if err != nil {
		message := redactS3UploadError(err.Error(), setting)
		_ = model.UpdateConversationS3UploadLogFields(log.Id, map[string]interface{}{
			"status":        model.ConversationS3UploadStatusFailed,
			"updated_at":    common.GetTimestamp(),
			"finished_at":   common.GetTimestamp(),
			"error_message": message,
		})
		return fmt.Errorf("upload %s to s3://%s/%s: %s", target.FileName, setting.Bucket, target.ObjectKey, message)
	}

	return model.UpdateConversationS3UploadLogFields(log.Id, map[string]interface{}{
		"status":         model.ConversationS3UploadStatusSucceeded,
		"updated_at":     common.GetTimestamp(),
		"finished_at":    common.GetTimestamp(),
		"content_sha256": result.ContentSHA256,
		"etag":           result.ETag,
		"file_size":      result.FileSize,
	})
}

func uploadS3ObjectFromFile(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, localPath, objectKey string, onProgress s3UploadProgress) (s3UploadResult, error) {
	setting = normalizeConversationS3Setting(setting)
	if client == nil {
		var err error
		client, err = newConversationS3HTTPClient(setting)
		if err != nil {
			return s3UploadResult{}, err
		}
		defer client.CloseIdleConnections()
	}
	info, err := os.Stat(localPath)
	if err != nil {
		return s3UploadResult{}, err
	}
	fileSize := info.Size()
	if fileSize > s3SinglePutThresholdBytes {
		return uploadS3ObjectMultipart(ctx, client, setting, localPath, objectKey, fileSize, onProgress)
	}
	payloadFileSize, payloadHash, err := hashFileSHA256(localPath)
	if err != nil {
		return s3UploadResult{}, err
	}
	return uploadS3ObjectSingleWithStyles(ctx, client, setting, localPath, objectKey, payloadHash, payloadFileSize, onProgress)
}

func uploadS3ObjectSingleWithStyles(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, localPath, objectKey, payloadHash string, fileSize int64, onProgress s3UploadProgress) (s3UploadResult, error) {
	styles := s3UploadAddressingStyles(setting)
	// Addressing fallbacks and slow sends share one attempt budget.
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return s3UploadResult{}, err
		}
		state := s3TransferState{Part: 1, Parts: 1, Attempt: attempt, Total: fileSize}
		etag, last, err := putS3Object(ctx, client, setting, localPath, objectKey, payloadHash, state, styles[0])
		if err == nil {
			if onProgress != nil {
				onProgress(fileSize, fileSize, 1, 1)
			}
			return s3UploadResult{ContentSHA256: payloadHash, ETag: strings.Trim(etag, `"`), FileSize: fileSize}, nil
		}
		if ctx.Err() != nil {
			return s3UploadResult{}, ctx.Err()
		}
		if attempt == s3MaxPutAttempts {
			return s3UploadResult{}, err
		}
		if errors.Is(err, errS3TransferSlow) {
			if err := last.waitForRetry(ctx, time.Second<<(attempt-1)); err != nil {
				return s3UploadResult{}, err
			}
			continue
		}
		if len(styles) == 1 {
			return s3UploadResult{}, err
		}
		styles = styles[1:]
		if !last.LastProgress.IsZero() {
			last.Phase = "retrying"
			last.publish(ctx)
		}
	}
}

func s3UploadAddressingStyles(setting conversation_log_setting.S3Setting) []bool {
	styles := []bool{false, true}
	if !s3EndpointSupportsVirtualHosted(setting.Endpoint, setting.Bucket) {
		styles = []bool{true}
	}
	return styles
}

func hashFileSHA256(localPath string) (int64, string, error) {
	file, err := os.Open(localPath)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	h := sha256.New()
	n, err := io.Copy(h, file)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

func uploadS3ObjectMultipart(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, localPath, objectKey string, fileSize int64, onProgress s3UploadProgress) (s3UploadResult, error) {
	if fileSize <= 0 {
		return s3UploadResult{}, fmt.Errorf("multipart upload requires a non-empty file")
	}
	endpointURL, err := normalizeS3Endpoint(setting.Endpoint)
	if err != nil {
		return s3UploadResult{}, err
	}
	// Negotiate addressing only before we have an upload ID. Never replay a
	// multipart session (including a possibly successful completion) on another URL.
	var uploadID string
	var pathStyle bool
	var initErrors []error
	for _, pathStyle = range s3UploadAddressingStyles(setting) {
		if err := ctx.Err(); err != nil {
			return s3UploadResult{}, err
		}
		state := s3TransferState{Phase: "initiating", Total: fileSize}
		uploadID, err = state.awaitControl(ctx, func(ctx context.Context) (string, error) {
			return initiateS3MultipartUpload(ctx, client, setting, endpointURL, objectKey, pathStyle)
		})
		if err == nil {
			break
		}
		initErrors = append(initErrors, fmt.Errorf("initiate multipart (path-style=%t): %w", pathStyle, err))
	}
	if err != nil {
		return s3UploadResult{}, errors.Join(initErrors...)
	}
	completed := false
	defer func() {
		if !completed {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			_ = abortS3MultipartUpload(cleanupCtx, client, setting, endpointURL, objectKey, uploadID, pathStyle)
		}
	}()

	file, err := os.Open(localPath)
	if err != nil {
		return s3UploadResult{}, err
	}
	defer file.Close()

	partSize := calculateS3MultipartPartSize(fileSize)
	totalParts := int((fileSize + partSize - 1) / partSize)
	if totalParts > int(s3MultipartMaxParts) {
		return s3UploadResult{}, fmt.Errorf("multipart upload would exceed %d parts", s3MultipartMaxParts)
	}
	parts := make([]s3CompletedPart, 0, totalParts)
	overallHasher := sha256.New()
	copyBuf := make([]byte, s3MultipartCopyBufferBytes)

	var uploaded int64
	for partNumber := 1; uploaded < fileSize; partNumber++ {
		if err := ctx.Err(); err != nil {
			return s3UploadResult{}, err
		}
		partBytes := partSize
		if remaining := fileSize - uploaded; remaining < partBytes {
			partBytes = remaining
		}
		partHasher := sha256.New()
		if _, err := io.CopyBuffer(io.MultiWriter(partHasher, overallHasher), io.NewSectionReader(file, uploaded, partBytes), copyBuf); err != nil {
			return s3UploadResult{}, err
		}
		partHash := hex.EncodeToString(partHasher.Sum(nil))
		state := s3TransferState{Part: partNumber, Parts: totalParts, Confirmed: uploaded, Total: fileSize}
		etag, err := uploadS3MultipartPartWithRetry(ctx, client, setting, endpointURL, objectKey, uploadID, state, file, partBytes, partHash, pathStyle)
		if err != nil {
			return s3UploadResult{}, err
		}
		parts = append(parts, s3CompletedPart{PartNumber: partNumber, ETag: etag})
		uploaded += partBytes
		if onProgress != nil {
			onProgress(uploaded, fileSize, partNumber, totalParts)
		}
	}
	state := s3TransferState{Phase: "completing", Total: fileSize, Confirmed: uploaded, LastProgress: time.Now()}
	etag, err := state.awaitControl(ctx, func(ctx context.Context) (string, error) {
		return completeS3MultipartUpload(ctx, client, setting, endpointURL, objectKey, uploadID, parts, pathStyle)
	})
	if err != nil {
		return s3UploadResult{}, fmt.Errorf("complete multipart: %w", err)
	}
	completed = true
	return s3UploadResult{
		ContentSHA256: hex.EncodeToString(overallHasher.Sum(nil)),
		ETag:          strings.Trim(etag, `"`),
		FileSize:      fileSize,
	}, nil
}

func calculateS3MultipartPartSize(fileSize int64) int64 {
	partSize := s3MultipartDefaultPartSize
	if partSize < s3MultipartMinPartSize {
		partSize = s3MultipartMinPartSize
	}
	required := (fileSize + s3MultipartMaxParts - 1) / s3MultipartMaxParts
	if required > partSize {
		partSize = roundUpS3PartSize(required)
	}
	return partSize
}

func roundUpS3PartSize(size int64) int64 {
	const mib = int64(1) << 20
	if size <= 0 {
		return mib
	}
	return ((size + mib - 1) / mib) * mib
}

func initiateS3MultipartUpload(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, endpointURL *url.URL, objectKey string, pathStyle bool) (string, error) {
	reqURL := buildS3ObjectURL(endpointURL, setting.Bucket, objectKey, pathStyle)
	q := reqURL.Query()
	q.Set("uploads", "")
	reqURL.RawQuery = q.Encode()
	resp, err := sendS3Request(ctx, client, http.MethodPost, reqURL, http.NoBody, 0, s3EmptyPayloadHash, setting)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result s3InitiateMultipartUploadResult
	if err := xml.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	if strings.TrimSpace(result.UploadID) == "" {
		return "", fmt.Errorf("S3 multipart upload id is empty")
	}
	return result.UploadID, nil
}

// UploadPart is idempotent for a fixed (key, upload ID, part number).
// Reopen the exact byte range and sign a fresh request on every attempt.
func uploadS3MultipartPartWithRetry(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, endpointURL *url.URL, objectKey, uploadID string, state s3TransferState, file io.ReaderAt, partBytes int64, payloadHash string, pathStyle bool) (string, error) {
	reqURL := buildS3ObjectURL(endpointURL, setting.Bucket, objectKey, pathStyle)
	q := reqURL.Query()
	q.Set("partNumber", strconv.Itoa(state.Part))
	q.Set("uploadId", uploadID)
	reqURL.RawQuery = q.Encode()
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		state.Attempt = attempt
		etag, last, err := state.put(ctx, client, setting, reqURL, io.NewSectionReader(file, state.Confirmed, partBytes), partBytes, payloadHash)
		if err == nil && strings.TrimSpace(etag) == "" {
			err = errS3PartMissingETag
		}
		if err == nil {
			return etag, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if attempt == s3MaxPutAttempts || !retryableS3PartError(err) {
			return "", fmt.Errorf("upload part %d (attempt %d): %w", state.Part, attempt, err)
		}
		if err := last.waitForRetry(ctx, time.Second<<(attempt-1)); err != nil {
			return "", err
		}
	}
}

// A malformed proxy handshake can put arbitrary bytes (including a Basic
// auth header) into a net/http error. Keep the cause for retry classification
// but never propagate its text to the job log or the settings UI.
type s3ProxyTransportError struct{ cause error }

func (e *s3ProxyTransportError) Error() string {
	if status, ok := errors.AsType[*s3ProxyConnectError](e.cause); ok {
		return status.Error()
	}
	if errors.Is(e.cause, context.DeadlineExceeded) {
		return "S3 request through proxy timed out"
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](e.cause); ok {
		return "S3 TLS verification failed while using proxy"
	}
	return "S3 request through proxy failed"
}

func (e *s3ProxyTransportError) Unwrap() error { return e.cause }

type s3ProxyConnectError struct{ status int }

func (e *s3ProxyConnectError) Error() string {
	return fmt.Sprintf("S3 proxy CONNECT failed (HTTP %d)", e.status)
}

type s3HTTPError struct {
	status int
	body   string
}

func (e *s3HTTPError) Error() string { return fmt.Sprintf("HTTP %d %s", e.status, e.body) }

func retryableS3PartError(err error) bool {
	if e, ok := errors.AsType[*s3HTTPError](err); ok {
		switch e.status {
		case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		// S3 can report a transient request-body timeout as HTTP 400.
		var detail struct{ Code string }
		return e.status == http.StatusBadRequest && xml.Unmarshal([]byte(e.body), &detail) == nil && detail.Code == "RequestTimeout"
	}
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		return true
	}
	return errors.Is(err, errS3TransferSlow) || errors.Is(err, errS3TransferStalled) || errors.Is(err, errS3ResponseTimeout) ||
		errors.Is(err, errS3PartMissingETag) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNREFUSED)
}

func completeS3MultipartUpload(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, endpointURL *url.URL, objectKey, uploadID string, parts []s3CompletedPart, pathStyle bool) (string, error) {
	payload, err := xml.Marshal(s3CompleteMultipartUpload{Parts: parts})
	if err != nil {
		return "", err
	}
	reqURL := buildS3ObjectURL(endpointURL, setting.Bucket, objectKey, pathStyle)
	q := reqURL.Query()
	q.Set("uploadId", uploadID)
	reqURL.RawQuery = q.Encode()
	payloadHash := sha256HexString(string(payload))
	resp, err := sendS3Request(ctx, client, http.MethodPost, reqURL, bytes.NewReader(payload), int64(len(payload)), payloadHash, setting)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result s3CompleteMultipartUploadResult
	if err := xml.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	if strings.TrimSpace(result.ETag) == "" {
		return "", fmt.Errorf("S3 multipart complete returned empty ETag")
	}
	return result.ETag, nil
}

func abortS3MultipartUpload(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, endpointURL *url.URL, objectKey, uploadID string, pathStyle bool) error {
	if strings.TrimSpace(uploadID) == "" {
		return nil
	}
	reqURL := buildS3ObjectURL(endpointURL, setting.Bucket, objectKey, pathStyle)
	q := reqURL.Query()
	q.Set("uploadId", uploadID)
	reqURL.RawQuery = q.Encode()
	resp, err := sendS3Request(ctx, client, http.MethodDelete, reqURL, http.NoBody, 0, s3EmptyPayloadHash, setting)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}

func putS3Object(ctx context.Context, client *http.Client, setting conversation_log_setting.S3Setting, localPath, objectKey, payloadHash string, state s3TransferState, pathStyle bool) (string, s3TransferState, error) {
	file, err := os.Open(localPath)
	if err != nil {
		return "", state, err
	}
	defer file.Close()

	endpointURL, err := normalizeS3Endpoint(setting.Endpoint)
	if err != nil {
		return "", state, err
	}
	reqURL := buildS3ObjectURL(endpointURL, setting.Bucket, objectKey, pathStyle)
	return state.put(ctx, client, setting, reqURL, file, state.Total, payloadHash)
}

func sendS3Request(ctx context.Context, client *http.Client, method string, reqURL *url.URL, body io.Reader, contentLength int64, payloadHash string, setting conversation_log_setting.S3Setting) (*http.Response, error) {
	if body == nil {
		body = http.NoBody
	}
	req, err := http.NewRequestWithContext(ctx, method, reqURL.String(), body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = contentLength
	req.Header.Set("x-amz-content-sha256", payloadHash)
	req.Header.Set("x-amz-date", time.Now().UTC().Format("20060102T150405Z"))
	signS3Request(req, setting, payloadHash)

	resp, err := client.Do(req)
	if err != nil {
		if strings.TrimSpace(setting.Proxy.URL) != "" {
			return nil, &s3ProxyTransportError{cause: err}
		}
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, s3UploadMaxErrorBody))
		return nil, &s3HTTPError{status: resp.StatusCode, body: strings.TrimSpace(string(respBody))}
	}
	return resp, nil
}

func normalizeS3Endpoint(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("empty endpoint")
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("unsupported endpoint scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("endpoint host is empty")
	}
	return parsed, nil
}

func buildS3ObjectURL(endpoint *url.URL, bucket, objectKey string, pathStyle bool) *url.URL {
	u := *endpoint
	if pathStyle {
		u.Path = joinS3URLPath(u.Path, bucket, objectKey)
		return &u
	}
	u.Host = bucket + "." + u.Host
	u.Path = joinS3URLPath(u.Path, objectKey)
	return &u
}

func joinS3URLPath(parts ...string) string {
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.Trim(part, "/")
		if part != "" {
			cleaned = append(cleaned, part)
		}
	}
	if len(cleaned) == 0 {
		return "/"
	}
	return "/" + path.Join(cleaned...)
}

func s3EndpointSupportsVirtualHosted(endpoint, bucket string) bool {
	parsed, err := normalizeS3Endpoint(endpoint)
	if err != nil {
		return true
	}
	host := parsed.Hostname()
	if strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil {
		return false
	}
	if parsed.Scheme == "https" && strings.Contains(bucket, ".") {
		return false
	}
	return true
}

func signS3Request(req *http.Request, setting conversation_log_setting.S3Setting, payloadHash string) {
	amzDate := req.Header.Get("x-amz-date")
	dateStamp := amzDate[:8]
	credentialScope := dateStamp + "/" + setting.Region + "/s3/aws4_request"
	headers := map[string]string{
		"host":                 req.URL.Host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	signedNames := make([]string, 0, len(headers))
	for name := range headers {
		signedNames = append(signedNames, name)
	}
	sort.Strings(signedNames)
	canonicalHeaders := strings.Builder{}
	for _, name := range signedNames {
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(strings.TrimSpace(headers[name]))
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(signedNames, ";")
	canonicalRequest := strings.Join([]string{
		req.Method,
		s3CanonicalURI(req.URL),
		req.URL.RawQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256HexString(canonicalRequest),
	}, "\n")
	signature := hex.EncodeToString(hmacSHA256(s3SigningKey(setting.SecretKey, dateStamp, setting.Region), stringToSign))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+setting.AccessKey+"/"+credentialScope+", SignedHeaders="+signedHeaders+", Signature="+signature)
}

func s3CanonicalURI(u *url.URL) string {
	escaped := u.EscapedPath()
	if escaped == "" {
		return "/"
	}
	return escaped
}

func s3SigningKey(secret, dateStamp, region string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, "s3")
	return hmacSHA256(kService, "aws4_request")
}

func hmacSHA256(key []byte, value string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(value))
	return mac.Sum(nil)
}

func sha256HexString(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func newConversationS3HTTPClient(setting conversation_log_setting.S3Setting) (*http.Client, error) {
	proxyURL, err := setting.Proxy.TransportURL(setting.Endpoint)
	if err != nil {
		return nil, err
	}
	// A nil Proxy is deliberately direct, independent of process-wide proxy
	// variables. A non-nil proxy and its pool belong to this destination alone.
	transport := &http.Transport{
		ForceAttemptHTTP2: true,
		// Without these timeouts an unresponsive S3 endpoint (e.g. a stalled
		// upload that never returns a response) makes client.Do block forever,
		// hanging the whole export job and stalling every later export. Bound
		// each phase so a stuck upload fails instead of hanging indefinitely.
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: s3ResponseWaitLimit,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: 10 * time.Second,
	}
	if proxyURL != nil {
		// The S3 request (including SigV4) is sent only AFTER establishing
		// the tunnel and verifying the origin certificate. Never downgrade,
		// even on installations that allow insecure TLS for other traffic.
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		transport.Proxy = func(r *http.Request) (*url.URL, error) {
			if r.URL.Scheme != "https" || r.URL.User != nil {
				return nil, errors.New("An S3 proxy requires an HTTPS storage endpoint")
			}
			return proxyURL, nil
		}
		transport.OnProxyConnectResponse = func(_ context.Context, _ *url.URL, _ *http.Request, resp *http.Response) error {
			if resp.StatusCode != http.StatusOK {
				// Do not expose a proxy-supplied reason phrase.
				return &s3ProxyConnectError{status: resp.StatusCode}
			}
			return nil
		}
	} else if common.TLSInsecureSkipVerify {
		transport.TLSClientConfig = common.InsecureTLSConfig
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

func redactS3UploadError(message string, setting conversation_log_setting.S3Setting) string {
	for _, value := range []string{setting.AccessKey, setting.SecretKey, setting.Proxy.Password, setting.Proxy.SealedPassword} {
		if value != "" {
			message = strings.ReplaceAll(message, value, "[redacted]")
		}
	}
	return message
}
