package model

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/internal/monthdelivery"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Only a hint: the durable outbox, not this coalescing process-local signal,
// is the source of truth. Polling still covers captures from other nodes.
var sftpQueueChanged = make(chan struct{}, 1)

func SFTPQueueChanges() <-chan struct{} { return sftpQueueChanged }

// Independent of source partitions and S3. After successful publication only
// the request digest and batch receipt are required for deduplication.
type ConversationSFTPItem struct {
	ID            int64  `gorm:"primaryKey;index:idx_csftp_queue,priority:4;index:idx_csftp_batch,priority:2"`
	Scope         string `gorm:"size:64;index:idx_csftp_queue,priority:1"`
	RequestDigest string `gorm:"size:64;uniqueIndex:uidx_csftp_request"`
	SourceDay     string `gorm:"size:10;index:idx_csftp_queue,priority:3"`
	BatchID       int64  `gorm:"index:idx_csftp_queue,priority:2;index:idx_csftp_batch,priority:1"`
	Payload       []byte `json:"-"`
}

type ConversationSFTPReject struct {
	Day      string `json:"date" gorm:"size:10;primaryKey"`
	Reason   string `json:"reason" gorm:"size:32;primaryKey"`
	Rejected int64  `json:"rejected"`
}

type ConversationSFTPBatch struct {
	ID        int64  `json:"id" gorm:"primaryKey;index:idx_csftp_attention,priority:2"`
	Scope     string `json:"-" gorm:"size:64;index:idx_csftp_state,priority:1"`
	SourceDay string `json:"source_day" gorm:"size:10"`
	Directory string `json:"directory" gorm:"size:10;index"`
	Status    string `json:"status" gorm:"size:16;index:idx_csftp_state,priority:2;index:idx_csftp_attention,priority:1"`
	Records   int    `json:"records"`
	Size      int64  `json:"size"`
	Digest    string `json:"digest" gorm:"size:64"`
	SentAt    int64  `json:"sent_at" gorm:"index"`
	CreatedAt int64  `json:"created_at"`
}

const (
	SFTPReady      = "ready"
	SFTPPublishing = "publishing"
	SFTPSent       = "sent"
	SFTPReturned   = "returned"
	SFTPCorrected  = "corrected"
	SFTPArchived   = "archived"
)

func prepareDeliveryItems(logs []*ConversationLog) ([]ConversationSFTPItem, []ConversationSFTPReject, error) {
	var items []ConversationSFTPItem
	var rejects []ConversationSFTPReject
	for _, log := range logs {
		if log == nil || log.Delivery == nil {
			continue
		}
		c := log.Delivery
		rec, reason := c.Qualify()
		if reason != "" {
			day := time.Unix(log.CreatedAt, 0).In(monthdelivery.Beijing).Format(monthdelivery.DayLayout)
			rejects = append(rejects, ConversationSFTPReject{Day: day, Reason: reason, Rejected: 1})
			continue
		}
		blob, err := rec.Encode()
		if err != nil {
			return nil, nil, err
		}
		items = append(items, ConversationSFTPItem{Scope: c.Scope, RequestDigest: rec.Meta.Key(), SourceDay: rec.Meta.RequestTime[:10], Payload: blob})
	}
	return items, rejects, nil
}

func saveDeliveryItems(tx *gorm.DB, items []ConversationSFTPItem, rejects []ConversationSFTPReject) error {
	for i := range items {
		item := &items[i]
		result := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "request_digest"}}, DoNothing: true}).Create(item)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			rejects = append(rejects, ConversationSFTPReject{Day: item.SourceDay, Reason: "duplicate", Rejected: 1})
		}
	}
	// Consistent counter lock order across concurrent log writers. A batch
	// full of unsupported IDs costs one update, not one update per request.
	slices.SortFunc(rejects, func(a, b ConversationSFTPReject) int {
		return cmp.Or(cmp.Compare(a.Day, b.Day), cmp.Compare(a.Reason, b.Reason))
	})
	for i := 0; i < len(rejects); {
		r := rejects[i]
		i++
		for i < len(rejects) && rejects[i].Day == r.Day && rejects[i].Reason == r.Reason {
			r.Rejected += rejects[i].Rejected
			i++
		}
		result := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "day"}, {Name: "reason"}},
			DoUpdates: clause.Assignments(map[string]any{"rejected": gorm.Expr("conversation_sftp_rejects.rejected + ?", r.Rejected)}),
		}).Create(&r)
		if result.Error != nil {
			return result.Error
		}
	}
	return nil
}

// NextSFTPDay uses the queue index for both an exact deadline day and the
// oldest pending day. Never sort the whole backlog by a computed priority.
func NextSFTPDay(ctx context.Context, scope, onlyDay string) (string, error) {
	q := LOG_DB.WithContext(ctx).Model(&ConversationSFTPItem{}).Where("scope = ? AND batch_id = 0", scope)
	if onlyDay != "" {
		q = q.Where("source_day = ?", onlyDay)
	}
	var day []string
	err := q.Order("source_day ASC").Limit(1).Pluck("source_day", &day).Error
	if err != nil || len(day) == 0 {
		return "", err
	}
	return day[0], nil
}

func SFTPItems(ctx context.Context, b ConversationSFTPBatch) monthdelivery.Fetch {
	return func(after int64) (int64, string, []byte, error) {
		var items []ConversationSFTPItem
		err := LOG_DB.WithContext(ctx).Select("id", "request_digest", "payload").Where("scope = ? AND batch_id = ? AND source_day = ? AND id > ?", b.Scope, b.ID, b.SourceDay, after).Order("id ASC").Limit(1).Find(&items).Error
		if err != nil || len(items) == 0 {
			return 0, "", nil, err
		}
		item := items[0]
		return item.ID, item.RequestDigest, item.Payload, nil
	}
}

// Compress outside transactions. All rows must still be free at reservation time.
func ReserveSFTPBatch(ctx context.Context, b *ConversationSFTPBatch, archive *monthdelivery.Archive) error {
	if b.ID != 0 || len(archive.IDs) == 0 {
		return errors.New("invalid SFTP reservation")
	}
	b.Status, b.Records, b.Size, b.Digest = SFTPReady, len(archive.IDs), archive.Size, archive.SHA256
	return LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(b).Error; err != nil {
			return err
		}
		// Bound SQL parameters, not package records. A conflict in any
		// chunk must roll back both the receipt and every earlier chunk.
		for ids := range slices.Chunk(archive.IDs, 900) {
			q := tx.Model(&ConversationSFTPItem{}).Where("scope = ? AND source_day = ? AND batch_id = 0 AND id IN ?", b.Scope, b.SourceDay, ids).Update("batch_id", b.ID)
			if q.Error != nil {
				return q.Error
			}
			if q.RowsAffected != int64(len(ids)) {
				return errors.New("SFTP batch already reserved")
			}
		}
		return nil
	})
}

func RejectOversizeSFTP(ctx context.Context, scope, day string, id int64) error {
	return LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		q := tx.Model(&ConversationSFTPItem{}).Where("id = ? AND scope = ? AND batch_id = 0", id, scope).Updates(map[string]any{"batch_id": -1, "payload": nil})
		if q.Error != nil || q.RowsAffected == 0 {
			return q.Error
		}
		return saveDeliveryItems(tx, nil, []ConversationSFTPReject{{Day: day, Reason: "oversize", Rejected: 1}})
	})
}

func SetSFTPState(ctx context.Context, b ConversationSFTPBatch, next string, at int64) error {
	updates := map[string]any{"status": next}
	switch {
	case b.Status == SFTPReady && next == SFTPPublishing:
	case b.Status == SFTPPublishing && next == SFTPSent:
		updates["sent_at"] = at
	case (b.Status == SFTPSent || b.Status == SFTPArchived) && next == SFTPReturned:
	default:
		return errors.New("invalid SFTP transition")
	}
	return LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		q := tx.Model(&ConversationSFTPBatch{}).Where("id = ? AND scope = ? AND status = ? AND digest = ?", b.ID, b.Scope, b.Status, b.Digest).Updates(updates)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return errors.New("SFTP state changed")
		}
		if next == SFTPSent {
			return tx.Model(&ConversationSFTPItem{}).Where("batch_id = ?", b.ID).Update("payload", nil).Error
		}
		return nil
	})
}

// Release only a reservation which has never been published. The digest
// predicate fences off a sender staging an old directory at the deadline.
func ReleaseSFTPReservation(ctx context.Context, b ConversationSFTPBatch) error {
	return LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		q := tx.Where("id = ? AND scope = ? AND status = ? AND digest = ?", b.ID, b.Scope, SFTPReady, b.Digest).Delete(&ConversationSFTPBatch{})
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return errors.New("SFTP reservation no longer ready")
		}
		return tx.Model(&ConversationSFTPItem{}).Where("batch_id = ?", b.ID).Update("batch_id", 0).Error
	})
}

func NextSFTPBatch(ctx context.Context, scope string) (*ConversationSFTPBatch, error) {
	var rows []ConversationSFTPBatch
	err := LOG_DB.WithContext(ctx).Where("scope = ? AND status IN ?", scope, []string{SFTPReady, SFTPPublishing}).Order("id ASC").Limit(1).Find(&rows).Error
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

func SFTPPilotSent(ctx context.Context, scope string) (bool, error) {
	var count int64
	err := LOG_DB.WithContext(ctx).Model(&ConversationSFTPBatch{}).Where("scope = ? AND sent_at > 0 AND status <> ?", scope, SFTPCorrected).Count(&count).Error
	return count > 0, err
}

type SFTPSourceFile struct {
	Channel int
	Path    string
}

// LoadSFTPSource is a local, operator-only action. All source files are
// accepted or rolled back. An ordinary import cannot reset an old receipt;
// a correction must replace the exact set on a single returned batch.
func LoadSFTPSource(ctx context.Context, cfg monthdelivery.Config, sources []SFTPSourceFile, returnedID int64) (int, error) {
	if cfg.Mode != "queue" || returnedID < 0 || len(sources) == 0 {
		return 0, errors.New("SFTP queue mode required")
	}
	var count int
	err := LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var original ConversationSFTPBatch
		if returnedID != 0 {
			if err := tx.Where("id = ? AND scope = ? AND status = ?", returnedID, cfg.Scope, SFTPReturned).First(&original).Error; err != nil {
				return errors.New("SFTP return not found")
			}
			q := tx.Model(&original).Where("status = ?", SFTPReturned).Update("status", SFTPCorrected)
			if q.Error != nil || q.RowsAffected != 1 {
				return errors.New("SFTP return changed")
			}
		}
		store := func(rec monthdelivery.Record) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			body, err := rec.Encode()
			if err != nil {
				return err
			}
			item := ConversationSFTPItem{Scope: cfg.Scope, RequestDigest: rec.Meta.Key(), SourceDay: rec.Meta.RequestTime[:10], Payload: body}
			if returnedID == 0 {
				if err := tx.Create(&item).Error; err != nil {
					return errors.New("repeated request ID or unavailable SFTP queue")
				}
			} else {
				q := tx.Model(&ConversationSFTPItem{}).Where("scope = ? AND batch_id = ? AND request_digest = ? AND source_day = ?", cfg.Scope, returnedID, item.RequestDigest, item.SourceDay).Updates(map[string]any{"batch_id": 0, "payload": body})
				if q.Error != nil || q.RowsAffected != 1 {
					return errors.New("corrected request is not part of this return")
				}
			}
			count++
			return nil
		}
		for _, source := range sources {
			if err := cfg.ReadSource(source.Channel, source.Path, store); err != nil {
				return err
			}
		}
		if returnedID > 0 && count != original.Records {
			return errors.New("incomplete SFTP correction")
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// ResolveSFTPPublication requires an external receipt check, never merely an
// empty directory. It is not exposed over HTTP or called by the worker.
func ResolveSFTPPublication(ctx context.Context, cfg monthdelivery.Config, id int64, digest string, received bool) error {
	if cfg.Mode != "queue" || id <= 0 || len(digest) != 64 {
		return errors.New("invalid SFTP reconciliation")
	}
	b := ConversationSFTPBatch{ID: id, Scope: cfg.Scope, Digest: digest, Status: SFTPPublishing}
	if received {
		return SetSFTPState(ctx, b, SFTPSent, time.Now().Unix())
	}
	q := LOG_DB.WithContext(ctx).Model(&b).Where("scope = ? AND status = ? AND digest = ?", cfg.Scope, SFTPPublishing, digest).Update("status", SFTPReady)
	if q.Error != nil || q.RowsAffected != 1 {
		return errors.New("SFTP publication not found or changed")
	}
	return nil
}

func SFTPSentBatches(ctx context.Context, scope string) ([]ConversationSFTPBatch, error) {
	var batches []ConversationSFTPBatch
	err := LOG_DB.WithContext(ctx).Where("scope = ? AND status = ?", scope, SFTPSent).Find(&batches).Error
	return batches, err
}

func ArchiveSFTPBatches(ctx context.Context, scope string, before int64) error {
	return LOG_DB.WithContext(ctx).Model(&ConversationSFTPBatch{}).Where("scope = ? AND status = ? AND sent_at < ?", scope, SFTPSent, before).Update("status", SFTPArchived).Error
}

// Qualified counts unique eligible requests by data day. Uploads count
// successful transfers by send time (including previous-day tail packages).
type SFTPDaily struct {
	Qualified  int64 `json:"qualified"`
	Packages   int64 `json:"packages"`
	Records    int64 `json:"records"`
	Bytes      int64 `json:"bytes"`
	LastSentAt int64 `json:"last_sent_at"`
}

func SFTPToday(ctx context.Context, scope string, now time.Time) (*SFTPDaily, error) {
	y, m, d := now.In(monthdelivery.Beijing).Date()
	start := time.Date(y, m, d, 0, 0, 0, 0, monthdelivery.Beijing)
	day := start.Format(monthdelivery.DayLayout)
	from, until := start.Unix(), start.AddDate(0, 0, 1).Unix()
	db := LOG_DB.WithContext(ctx)
	// Count pending rows via the queue index, not a scan of all retained
	// request digests. A single statement sees both sides of a reservation.
	// Corrected batches have already put their original IDs back in the queue.
	pending := db.Model(&ConversationSFTPItem{}).Select("COUNT(*)").
		Where("scope = ? AND batch_id = 0 AND source_day = ?", scope, day)
	var result SFTPDaily
	err := db.Model(&ConversationSFTPBatch{}).Where("scope = ?", scope).
		Select(`(?) + COALESCE(SUM(CASE WHEN source_day = ? AND status <> ? THEN records ELSE 0 END), 0) AS qualified,
			COUNT(CASE WHEN sent_at >= ? AND sent_at < ? THEN 1 END) AS packages,
			COALESCE(SUM(CASE WHEN sent_at >= ? AND sent_at < ? THEN records ELSE 0 END), 0) AS records,
			COALESCE(SUM(CASE WHEN sent_at >= ? AND sent_at < ? THEN size ELSE 0 END), 0) AS bytes,
			COALESCE(MAX(sent_at), 0) AS last_sent_at`,
			pending, day, SFTPCorrected, from, until,
			from, until, from, until).
		Scan(&result).Error
	return &result, err
}

type SFTPOverview struct {
	Returned  int64                    `json:"returned"`
	Pending   int64                    `json:"pending"`
	Held      int64                    `json:"held"`
	Batches   []ConversationSFTPBatch  `json:"batches"`
	Attention []ConversationSFTPBatch  `json:"attention"`
	Rejects   []ConversationSFTPReject `json:"rejects"`
}

func SFTPStats(ctx context.Context, scope string, since string) (SFTPOverview, error) {
	var result SFTPOverview
	db := LOG_DB.WithContext(ctx)
	if err := db.Model(&ConversationSFTPItem{}).Where("batch_id = 0 AND scope = ?", scope).Count(&result.Pending).Error; err != nil {
		return result, err
	}
	if err := db.Model(&ConversationSFTPItem{}).Where("batch_id = 0 AND scope <> ?", scope).Count(&result.Held).Error; err != nil {
		return result, err
	}
	var reserved int64
	if err := db.Model(&ConversationSFTPBatch{}).Select("COALESCE(SUM(records), 0)").Where("scope <> ? AND status IN ?", scope, []string{SFTPReady, SFTPPublishing}).Scan(&reserved).Error; err != nil {
		return result, err
	}
	result.Held += reserved
	if err := db.Model(&ConversationSFTPBatch{}).Where("status = ?", SFTPReturned).Count(&result.Returned).Error; err != nil {
		return result, err
	}
	if err := db.Order("id DESC").Limit(50).Find(&result.Batches).Error; err != nil {
		return result, err
	}
	if len(result.Batches) == 50 {
		oldest := result.Batches[len(result.Batches)-1].ID
		if err := db.Where("id < ? AND status IN ?", oldest, []string{SFTPReturned, SFTPPublishing}).Order("id ASC").Limit(50).Find(&result.Attention).Error; err != nil {
			return result, err
		}
	}
	err := db.Where("day >= ?", since).Order("day DESC, rejected DESC").Find(&result.Rejects).Error
	return result, err
}

// SFTPCaptureChannels reads only the root-controlled capture flag and ID.
// Never load credentials, write back malformed settings or use SQL JSON
// operations that differ between SQLite, MySQL and PostgreSQL.
func SFTPCaptureChannels(ctx context.Context) ([]int, error) {
	var channels []Channel
	err := DB.WithContext(ctx).Select("id", "settings").Where("status = ?", common.ChannelStatusEnabled).Order("id ASC").Find(&channels).Error
	if err != nil {
		return nil, err
	}
	var ids []int
	for _, ch := range channels {
		var flags struct {
			Capture bool `json:"conversation_log_enabled"`
		}
		if ch.Id > 0 && common.UnmarshalJsonStr(ch.OtherSettings, &flags) == nil && flags.Capture {
			ids = append(ids, ch.Id)
		}
	}
	return ids, nil
}
