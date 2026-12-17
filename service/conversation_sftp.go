package service

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/internal/monthdelivery"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
)

var deliveryConfig atomic.Pointer[monthdelivery.Config]
var deliveryState atomic.Value
var deliveryReload = make(chan struct{}, 1)

// This path is independent of S3 admission and export. The normal channel,
// global capture and disk/capacity gates still apply in recordConversationLog.
func attachConversationSFTP(log *model.ConversationLog, s relaycommon.ConversationCaptureSnapshot) {
	cfg := deliveryConfig.Load()
	if cfg == nil {
		return
	}
	policy, ok := cfg.Channels[log.ChannelId]
	if !ok || !slices.Contains(policy.Models, log.UpstreamModelName) {
		return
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
		Format: log.FinalRequestFormat, Platform: policy.Platform, Model: log.UpstreamModelName,
		Status: s.StatusCode, SessionID: sessionID, CompletedAt: completed,
		Stream: log.IsStream, Truncated: s.Truncated,
	}
}

type ConversationSFTPStatus struct {
	model.SFTPOverview
	Connection *monthdelivery.ConnectionView `json:"connection,omitempty"`
	CanEdit    bool                          `json:"can_edit"`
	Mode       string                        `json:"mode"`
	State      string                        `json:"state"`
	Channels   int                           `json:"channels"`
}

func GetConversationSFTPStatus(ctx context.Context) (ConversationSFTPStatus, error) {
	data := ConversationSFTPStatus{Mode: "off"}
	data.State, _ = deliveryState.Load().(string)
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
	since := time.Now().In(monthdelivery.Beijing).AddDate(0, 0, -6).Format(monthdelivery.DayLayout)
	var err error
	data.SFTPOverview, err = model.SFTPStats(ctx, scope, since)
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
	view, err := monthdelivery.SaveConnection(u)
	if err == nil {
		select {
		case deliveryReload <- struct{}{}:
		default:
		}
	}
	return view, err
}

var ErrRecipientPolicy = errors.New("SFTP recipient restricted by operator policy")

func StartConversationSFTP(ctx context.Context, drain <-chan struct{}) <-chan struct{} {
	done := make(chan struct{})
	filename := os.Getenv("CONVERSATION_SFTP_CONFIG")
	if filename == "" || !common.ConversationLogStoreConfigured {
		close(done)
		return done
	}
	load := func() *monthdelivery.Config {
		cfg, err := monthdelivery.LoadConfig(filename)
		if err != nil {
			deliveryConfig.Store(nil)
			deliveryState.Store("configuration")
			common.SysError(common.LogText("SFTP delivery disabled: invalid operator configuration"))
			return nil
		}
		deliveryConfig.Store(&cfg)
		deliveryState.Store("queue")
		return &cfg
	}
	first := load()
	go func() {
		defer close(done)
		for cfg := first; ctx.Err() == nil; cfg = load() {
			if cfg != nil && common.IsMasterNode && cfg.Mode != "queue" {
				runSFTPDelivery(ctx, *cfg, drain)
			} else {
				select {
				case <-ctx.Done():
					return
				case <-drain:
					return
				case <-deliveryReload:
				}
			}
			select {
			case <-drain:
				return
			case <-ctx.Done():
				return
			default:
			}
		}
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

func nextDelivery(ctx context.Context, cfg monthdelivery.Config, now time.Time) (*model.ConversationSFTPBatch, *monthdelivery.Archive, error) {
	batch, err := model.NextSFTPBatch(ctx, cfg.Scope)
	if err != nil {
		return nil, nil, err
	}
	if batch != nil && batch.Status == model.SFTPPublishing {
		return batch, nil, nil
	}
	day, err := nextSFTPSource(ctx, cfg.Scope, now, batch)
	if err != nil || day == "" {
		return nil, nil, err
	}
	limit := 900 // also below the legacy SQLite host-parameter limit
	if cfg.Mode == "pilot" {
		limit = 300
	}
	if batch != nil {
		if batch.SourceDay != day || batch.Directory != sftpDirectory(day, now) || batch.Records > limit {
			if err := model.ReleaseSFTPReservation(ctx, *batch); err != nil {
				return nil, nil, err
			}
			batch = nil
		} else {
			limit = batch.Records
		}
	}
	if batch == nil {
		batch = &model.ConversationSFTPBatch{Scope: cfg.Scope, SourceDay: day, Directory: sftpDirectory(day, now)}
	}
	a, err := monthdelivery.Build("", batch.Directory, limit, model.SFTPItems(ctx, *batch))
	if errors.Is(err, monthdelivery.ErrOversize) && batch.ID == 0 && a != nil && len(a.IDs) == 1 {
		return nil, nil, model.RejectOversizeSFTP(ctx, cfg.Scope, batch.SourceDay, a.IDs[0])
	}
	if err != nil {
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

func runSFTPDelivery(ctx context.Context, cfg monthdelivery.Config, drain <-chan struct{}) {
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
		case <-deliveryReload:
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
			b, a, err = nextDelivery(ctx, cfg, now)
			switch {
			case err != nil:
				state = "packing_failed"
			case b == nil:
				state = "idle"
			case a == nil:
				state = "unconfirmed"
			default:
				select {
				case <-deliveryReload:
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
		delay := time.Minute
		if err != nil {
			if state == "" {
				state = "packing_failed"
			}
			// Never include server-supplied SSH banner/error text, credentials, or payloads.
			common.SysError(common.LogText("SFTP delivery paused: %s", state))
			delay = 2 * time.Minute
		}
		deliveryState.Store(state)
		select {
		case <-ctx.Done():
			return
		case <-deliveryReload:
			return
		case <-drain:
			return
		case <-time.After(delay):
		}
	}
}
