package service

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/internal/monthdelivery"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
)

var deliveryConfig atomic.Pointer[monthdelivery.Config]
var deliveryState atomic.Value
var deliveryProgress atomic.Pointer[SFTPPackProgress]
var deliveryMu sync.Mutex
var deliveryRuntime *sftpRuntime

// One owner per process; management operations are serialized. Capture reads
// an immutable snapshot without taking a lock or consulting the database.
type sftpRuntime struct {
	ctx     context.Context
	drain   <-chan struct{}
	cancel  context.CancelFunc
	stopped chan struct{}
}

// This path is independent of S3 admission and export. The normal channel,
// global capture and disk/capacity gates still apply in recordConversationLog.
func attachConversationSFTP(log *model.ConversationLog, s relaycommon.ConversationCaptureSnapshot, channelType int) {
	cfg := deliveryConfig.Load()
	if cfg == nil {
		return
	}
	policy, ok := cfg.Channels[log.ChannelId]
	if !ok {
		return
	}
	// Use the gateway's resolved upstream identity even when a provider
	// returns a different snapshot name. Never gate on a model catalogue.
	modelName := firstNonEmpty(strings.TrimSpace(log.UpstreamModelName), strings.TrimSpace(log.ModelName))
	if cfg.AutoDetect {
		policy.Platform = monthdelivery.PlatformForRequest(log.FinalRequestFormat, modelName)
		switch channelType {
		case constant.ChannelTypeAzure:
			policy.Platform = "azure"
		case constant.ChannelTypeVertexAi:
			policy.Platform = "vertex"
		case constant.ChannelTypeAws:
			if policy.Platform == "anthropic" {
				policy.Platform = "anthropic_on_aws"
			} else {
				policy.Platform = "aws"
			}
		}
	}
	// Never deliver an internally inferred conversation key (or a user ID)
	// as an explicit session ID. Convert also checks client_metadata.session_id.
	sessionID := log.SessionId
	if log.SessionIdConfidence != "high" {
		sessionID = ""
	}
	completed := s.ResponseTime
	if completed <= 0 {
		completed = s.RequestTime
	}
	log.Delivery = &monthdelivery.Candidate{
		Scope: cfg.Scope, Request: s.UpstreamRequestBody, Response: s.UpstreamResponseBodyRaw,
		Format: log.FinalRequestFormat, Platform: policy.Platform, Model: modelName,
		Status: s.StatusCode, SessionID: sessionID, CompletedAt: completed,
		Stream: log.IsStream, Truncated: s.Truncated,
	}
}

type SFTPPackProgress struct {
	Records     int   `json:"records"`
	Bytes       int64 `json:"bytes"`
	TargetBytes int64 `json:"target_bytes"`
}

type ConversationSFTPStatus struct {
	Today          *model.SFTPDaily  `json:"today,omitempty"`
	CurrentPackage *SFTPPackProgress `json:"current_package,omitempty"`
	model.SFTPOverview
	Connection *monthdelivery.ConnectionView `json:"connection,omitempty"`
	CanSwitch  bool                          `json:"can_switch"`
	CanEdit    bool                          `json:"can_edit"`
	Mode       string                        `json:"mode"`
	State      string                        `json:"state"`
	Channels   int                           `json:"channels"`
}

func GetConversationSFTPStatus(ctx context.Context) (ConversationSFTPStatus, error) {
	data := ConversationSFTPStatus{Mode: "off"}
	deliveryMu.Lock()
	data.CanSwitch = common.IsMasterNode && deliveryRuntime != nil && os.Getenv("CONVERSATION_SFTP_CONFIG") == ""
	data.State, _ = deliveryState.Load().(string)
	data.CurrentPackage = deliveryProgress.Load()
	if view, err := monthdelivery.ConnectionStatus(); err == nil {
		if !view.Saved {
			if recipient, e := monthdelivery.OperatorRecipient(os.Getenv("CONVERSATION_SFTP_CONFIG")); e == nil {
				view.Connection = recipient
			}
		}
		data.Connection = &view
		data.CanEdit = common.IsMasterNode
	}
	scope := ""
	if cfg := deliveryConfig.Load(); cfg != nil {
		data.Mode = cfg.Mode
		data.Channels = len(cfg.Channels)
		scope = cfg.Scope
	}
	deliveryMu.Unlock()
	now := time.Now().In(monthdelivery.Beijing)
	since := now.AddDate(0, 0, -6).Format(monthdelivery.DayLayout)
	var err error
	data.SFTPOverview, err = model.SFTPStats(ctx, scope, since)
	if err == nil && scope != "" {
		data.Today, err = model.SFTPToday(ctx, scope, now)
	}
	return data, err
}

func SaveSFTPConnection(u monthdelivery.ConnectionUpdate) (monthdelivery.ConnectionView, error) {
	if !common.IsMasterNode {
		return monthdelivery.ConnectionView{}, monthdelivery.ErrConnection
	}
	recipient, err := monthdelivery.OperatorRecipient(os.Getenv("CONVERSATION_SFTP_CONFIG"))
	if err != nil {
		return monthdelivery.ConnectionView{}, err
	}
	if (recipient.Host != "" && recipient.Host != strings.TrimSpace(u.Host)) || (recipient.Username != "" && recipient.Username != strings.TrimSpace(u.Username)) {
		return monthdelivery.ConnectionView{}, ErrRecipientPolicy
	}
	deliveryMu.Lock()
	defer deliveryMu.Unlock()
	view, err := monthdelivery.SaveConnection(u)
	if err == nil && deliveryRuntime != nil {
		deliveryRuntime.reload()
	}
	return view, err
}

var ErrRecipientPolicy = errors.New("SFTP recipient restricted by operator policy")
var ErrNoSFTPChannels = errors.New("no authorized capture channels available")

// The root switch grants this recipient the set of capture-enabled channels
// at activation. Never accept channel IDs or model overrides from the client.
func SetConversationSFTPEnabled(ctx context.Context, enabled bool, revision string) (monthdelivery.ConnectionView, error) {
	deliveryMu.Lock()
	defer deliveryMu.Unlock()
	if !common.IsMasterNode || deliveryRuntime == nil || os.Getenv("CONVERSATION_SFTP_CONFIG") != "" {
		return monthdelivery.ConnectionView{}, ErrRecipientPolicy
	}
	var ids []int
	if enabled {
		var err error
		ids, err = model.SFTPCaptureChannels(ctx)
		if err != nil {
			return monthdelivery.ConnectionView{}, err
		}
		if len(ids) == 0 {
			return monthdelivery.ConnectionView{}, ErrNoSFTPChannels
		}
	}
	view, err := monthdelivery.SwitchDelivery(revision, enabled, ids)
	if err != nil {
		return monthdelivery.ConnectionView{}, err
	}
	if !deliveryRuntime.reload() {
		return monthdelivery.ConnectionView{}, monthdelivery.ErrConnectionStorage
	}
	return view, nil
}

// Called under deliveryMu. Stop accepting records before cancelling I/O.
// Wait for the old sender to exit before allowing another to reserve a batch.
func (r *sftpRuntime) reload() bool {
	deliveryConfig.Store(nil)
	if r.cancel != nil {
		r.cancel()
		<-r.stopped
		r.cancel = nil
	}
	deliveryState.Store("")
	cfg, err := monthdelivery.RuntimeConfig(os.Getenv("CONVERSATION_SFTP_CONFIG"))
	if err != nil {
		deliveryState.Store("configuration")
		common.SysError(common.LogText("SFTP delivery disabled: invalid operator configuration"))
		return false
	}
	if cfg == nil {
		return true
	}
	deliveryConfig.Store(cfg)
	deliveryState.Store("queue")
	if common.IsMasterNode && cfg.Mode != "queue" {
		ctx, cancel := context.WithCancel(r.ctx)
		stopped := make(chan struct{})
		r.cancel, r.stopped = cancel, stopped
		deliveryState.Store("idle")
		go func() {
			defer close(stopped)
			runSFTPDelivery(ctx, *cfg, r.drain)
		}()
	}
	return true
}

func StartConversationSFTP(ctx context.Context, drain <-chan struct{}) <-chan struct{} {
	done := make(chan struct{})
	deliveryMu.Lock()
	defer deliveryMu.Unlock()
	if !common.ConversationLogStoreConfigured || deliveryRuntime != nil {
		close(done)
		return done
	}
	r := &sftpRuntime{ctx: ctx, drain: drain}
	deliveryRuntime = r
	r.reload()
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-drain:
		}
		deliveryMu.Lock()
		defer deliveryMu.Unlock()
		deliveryConfig.Store(nil)
		if r.cancel != nil {
			// Normal process shutdown drains the current file. Parent context
			// cancellation still interrupts it at the shutdown deadline.
			<-r.stopped
			r.cancel()
		}
		deliveryRuntime = nil
		deliveryState.Store("")
	}()
	return done
}

// Drain throughout the day instead of waiting until 00:00 to start a day's
// worth of transfers. At midnight flush yesterday first; after the deadline
// carry overdue data into the latest directory with a separate date note.
func sftpDeadlineDay(now time.Time) string {
	local := now.In(monthdelivery.Beijing)
	if local.Hour() == 0 && local.Minute() < 45 {
		return local.AddDate(0, 0, -1).Format(monthdelivery.DayLayout)
	}
	return ""
}

func sftpDirectory(day string, now time.Time) string {
	if day != "" && day == sftpDeadlineDay(now) {
		return day
	}
	return now.In(monthdelivery.Beijing).Format(monthdelivery.DayLayout)
}

// Preserve ready reservations except when yesterday's still-on-time records
// would sit behind historical imports. Never preempt an open transfer.
func nextSFTPSource(ctx context.Context, scope string, now time.Time, ready *model.ConversationSFTPBatch) (string, error) {
	if due := sftpDeadlineDay(now); due != "" && (ready == nil || ready.SourceDay != due) {
		day, err := model.NextSFTPDay(ctx, scope, due)
		if err != nil || day != "" {
			return day, err
		}
	}
	if ready != nil {
		return ready.SourceDay, nil
	}
	return model.NextSFTPDay(ctx, scope, "")
}

var errSFTPSkippedOversize = errors.New("oversize SFTP record rejected")

func nextDelivery(ctx context.Context, cfg monthdelivery.Config, now time.Time, pending *monthdelivery.BatchBuffer) (*model.ConversationSFTPBatch, *monthdelivery.Archive, error) {
	batch, err := model.NextSFTPBatch(ctx, cfg.Scope)
	if err != nil {
		return nil, nil, err
	}
	if batch != nil {
		pending.Reset()
		if batch.Status == model.SFTPPublishing {
			return batch, nil, nil
		}
	}
	day, err := nextSFTPSource(ctx, cfg.Scope, now, batch)
	if err != nil {
		return nil, nil, err
	}
	if day == "" {
		pending.Reset()
		return nil, nil, nil
	}
	directory := sftpDirectory(day, now)
	if batch != nil && (batch.SourceDay != day || batch.Directory != directory || cfg.Mode == "pilot" && batch.Records > 300) {
		if err := model.ReleaseSFTPReservation(ctx, *batch); err != nil {
			return nil, nil, err
		}
		batch = nil
	}
	if batch == nil {
		batch = &model.ConversationSFTPBatch{Scope: cfg.Scope, SourceDay: day, Directory: directory}
	}
	fetch := model.SFTPItems(ctx, *batch)
	var a *monthdelivery.Archive
	switch {
	case batch.ID != 0:
		// Retries always replay their exact reservation, including old small batches.
		a, err = monthdelivery.Replay(directory, batch.Records, batch.Digest, fetch)
	case cfg.Mode == "automatic":
		closedDay := day < now.In(monthdelivery.Beijing).Format(monthdelivery.DayLayout)
		a, err = pending.Collect(day, directory, closedDay, fetch)
	default:
		// Manual pilot and offline operator operations retain immediate packaging.
		a, err = monthdelivery.Build("", directory, 300, fetch)
	}
	if errors.Is(err, monthdelivery.ErrOversize) && batch.ID == 0 && a != nil && len(a.IDs) == 1 {
		if rejectErr := model.RejectOversizeSFTP(ctx, cfg.Scope, day, a.IDs[0]); rejectErr != nil {
			return nil, nil, rejectErr
		}
		return nil, nil, errSFTPSkippedOversize
	}
	if err != nil || a == nil {
		return nil, nil, err
	}
	if batch.ID == 0 {
		err = model.ReserveSFTPBatch(ctx, batch, a)
	} else if batch.Digest != a.SHA256 || batch.Size != a.Size || batch.Records != len(a.IDs) {
		err = errors.New("reserved SFTP batch changed")
	}
	if err != nil {
		a.Remove()
		return nil, nil, err
	}
	return batch, a, nil
}

func publishDelivery(ctx context.Context, remote *monthdelivery.Remote, b *model.ConversationSFTPBatch, a *monthdelivery.Archive) error {
	err := remote.Publish(a, b.Directory, b.SourceDay, b.ID, func() error {
		if b.Directory != sftpDirectory(b.SourceDay, time.Now()) {
			return errors.New("delivery date rolled over")
		}
		if err := model.SetSFTPState(ctx, *b, model.SFTPPublishing, 0); err != nil {
			return err
		}
		b.Status = model.SFTPPublishing
		return nil
	})
	if err != nil {
		return err
	}
	return model.SetSFTPState(ctx, *b, model.SFTPSent, time.Now().Unix())
}

func reviewDeliveryReturns(ctx context.Context, remote *monthdelivery.Remote, batches []model.ConversationSFTPBatch, now time.Time) error {
	days := make(map[string]map[string]bool)
	for _, b := range batches {
		files, ok := days[b.Directory]
		if !ok {
			var err error
			files, err = remote.Returns(ctx, b.Directory)
			if err != nil {
				return err
			}
			days[b.Directory] = files
		}
		name := monthdelivery.PackageName(b.ID)
		if files[name+".reason.txt"] || files[strings.TrimSuffix(name, ".tar.gz")+".reason.txt"] {
			if err := model.SetSFTPState(ctx, b, model.SFTPReturned, 0); err != nil {
				return err
			}
		}
	}
	if len(batches) == 0 {
		return nil
	}
	return model.ArchiveSFTPBatches(ctx, batches[0].Scope, now.Unix()-7*86400)
}

// A minute poll covers other writers. Always wake at the Beijing date boundary,
// even if the last poll started just before midnight and no more records arrive.
func sftpIdleDelay(started, now time.Time) time.Duration {
	y, m, d := started.In(monthdelivery.Beijing).Date()
	midnight := time.Date(y, m, d+1, 0, 0, 0, 0, monthdelivery.Beijing)
	return max(0, min(time.Minute, midnight.Sub(now)))
}

func runSFTPDelivery(ctx context.Context, cfg monthdelivery.Config, drain <-chan struct{}) {
	var pending monthdelivery.BatchBuffer
	defer pending.Reset()
	defer deliveryProgress.Store(nil)
	var review time.Time
	var remote *monthdelivery.Remote
	closeRemote := func() {
		if remote != nil {
			remote.Close()
			remote = nil
		}
	}
	defer closeRemote()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-drain:
			return
		default:
		}
		now := time.Now()
		var state string
		var err error
		if !now.Before(review) {
			review = now.Add(15 * time.Minute)
			var sent []model.ConversationSFTPBatch
			sent, err = model.SFTPSentBatches(ctx, cfg.Scope)
			if err == nil && len(sent) > 0 {
				if remote == nil {
					remote, err = cfg.Dial(ctx)
				}
				if err == nil {
					err = reviewDeliveryReturns(ctx, remote, sent, now)
				}
			}
			if err != nil {
				state = "review_failed"
			}
		}
		if cfg.Mode == "pilot" && err == nil {
			var sent bool
			sent, err = model.SFTPPilotSent(ctx, cfg.Scope)
			if sent {
				state = "pilot_sent"
			}
		}
		if err == nil && state == "" {
			deliveryState.Store("packing")
			var b *model.ConversationSFTPBatch
			var a *monthdelivery.Archive
			b, a, err = nextDelivery(ctx, cfg, now, &pending)
			records, size := pending.Progress()
			if cfg.Mode == "automatic" {
				deliveryProgress.Store(&SFTPPackProgress{Records: records, Bytes: size, TargetBytes: monthdelivery.TargetBytes})
			}
			switch {
			case errors.Is(err, errSFTPSkippedOversize):
				// Already rejected in the outbox. Continue immediately with its successor.
				continue
			case err == nil && b == nil && records > 0:
				state = "collecting"
			case err != nil:
				state = "packing_failed"
			case b == nil:
				state = "idle"
			case a == nil:
				state = "unconfirmed"
			default:
				select {
				case <-ctx.Done():
					a.Remove()
					return
				case <-drain:
					a.Remove()
					return
				default:
				}
				deliveryState.Store("uploading")
				if remote == nil {
					remote, err = cfg.Dial(ctx)
				}
				if err == nil {
					err = publishDelivery(ctx, remote, b, a)
				}
				a.Remove()
				if err == nil {
					continue
				}
				state = "upload_failed"
			}
		}
		closeRemote()
		if ctx.Err() != nil {
			return
		}
		delay := time.Minute
		if err != nil {
			if state == "" {
				state = "packing_failed"
			}
			// Never include server-supplied SSH banner/error text, credentials, or payloads.
			common.SysError(common.LogText("SFTP delivery paused: %s", state))
			delay = 2 * time.Minute
		}
		var wake <-chan struct{}
		if state == "idle" || state == "collecting" {
			delay = sftpIdleDelay(now, time.Now())
			wake = model.SFTPQueueChanges()
		}
		deliveryState.Store(state)
		select {
		case <-wake:
			continue
		case <-ctx.Done():
			return
		case <-drain:
			return
		case <-time.After(delay):
		}
	}
}
