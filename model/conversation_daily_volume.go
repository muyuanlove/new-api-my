package model

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	volumeDaySeconds = 24 * 3600
	volumeUTCOffset  = 8 * 3600
)

func conversationVolumeDay(ts int64) int64 {
	return ts - (ts+volumeUTCOffset)%volumeDaySeconds
}

// ConversationDailyVolume survives log retention. Backup counters here contain
// only removed jobs; live jobs remain their own authoritative history.
type ConversationDailyVolume struct {
	DayStart              int64 `gorm:"primaryKey;autoIncrement:false"`
	CaptureSince          int64
	CapturedBytes         int64
	CapturedRecords       int64
	ArchivedBackupBytes   int64
	ArchivedBackupRecords int64
}

func migrateConversationDailyVolumes(db *gorm.DB, now int64) error {
	if err := db.AutoMigrate(&ConversationDailyVolume{}); err != nil {
		return err
	}
	// Zero is never a UTC+8 midnight. Reserve it for the immutable coverage
	// boundary instead of scanning a large, already partially purged log store.
	return db.Clauses(clause.OnConflict{DoNothing: true}).
		Create(&ConversationDailyVolume{CaptureSince: now}).Error
}

func recordConversationCapture(tx *gorm.DB, logs []*ConversationLog) error {
	byDay := make(map[int64]ConversationDailyVolume)
	for _, log := range logs {
		day := conversationVolumeDay(log.CreatedAt)
		v := byDay[day]
		v.DayStart = day
		v.CapturedBytes += max(log.StorageBytes, 0)
		v.CapturedRecords++
		byDay[day] = v
	}
	// One upsert per day in this write batch, in a consistent lock order
	// when concurrent writers straddle midnight.
	for _, day := range slices.Sorted(maps.Keys(byDay)) {
		if err := addConversationDailyVolume(tx, byDay[day]); err != nil {
			return err
		}
	}
	return nil
}

func addConversationDailyVolume(tx *gorm.DB, v ConversationDailyVolume) error {
	return tx.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "day_start"}},
		DoUpdates: clause.Assignments(map[string]any{
			"captured_bytes":          gorm.Expr("conversation_daily_volumes.captured_bytes + ?", v.CapturedBytes),
			"captured_records":        gorm.Expr("conversation_daily_volumes.captured_records + ?", v.CapturedRecords),
			"archived_backup_bytes":   gorm.Expr("conversation_daily_volumes.archived_backup_bytes + ?", v.ArchivedBackupBytes),
			"archived_backup_records": gorm.Expr("conversation_daily_volumes.archived_backup_records + ?", v.ArchivedBackupRecords),
		}),
	}).Create(&v).Error
}

type ConversationBucketVolume struct {
	Bucket  string `json:"bucket"`
	Bytes   int64  `json:"bytes"`
	Objects int64  `json:"objects"`
}

type ConversationVolumeDay struct {
	Date            string                     `json:"date"`
	CaptureCoverage string                     `json:"capture_coverage"`
	CapturedBytes   int64                      `json:"captured_bytes"`
	CapturedRecords int64                      `json:"captured_records"`
	BackupBytes     int64                      `json:"backup_bytes"`
	BackupRecords   int64                      `json:"backup_records"`
	BucketBytes     int64                      `json:"bucket_bytes"`
	BucketObjects   int64                      `json:"bucket_objects"`
	Buckets         []ConversationBucketVolume `json:"buckets"`
}

type ConversationDailyStats struct {
	CaptureSince string                  `json:"capture_since"`
	Days         []ConversationVolumeDay `json:"days"`
}

// GetConversationDailyStats counts captures on creation, compressed S3 exports
// once per completed job, and actual successful copies on each object's finish
// date. A partial fan-out can have writes even if the backup never completes.
func GetConversationDailyStats(ctx context.Context, now int64, days int) (ConversationDailyStats, error) {
	var stats ConversationDailyStats
	if days <= 0 {
		days = 7
	}
	days = min(days, 30)
	today := conversationVolumeDay(now)
	start := today - int64(days-1)*volumeDaySeconds
	db := LOG_DB.WithContext(ctx)
	// Arithmetic on epoch seconds avoids the database/session time zone and
	// integer-division differences across SQLite, PostgreSQL and MySQL.
	dayExpr := fmt.Sprintf("(finished_at - ((finished_at + %d) %% %d))", volumeUTCOffset, volumeDaySeconds)
	saved := db.Model(&ConversationDailyVolume{}).
		Select("day_start, capture_since, captured_bytes, captured_records, archived_backup_bytes, archived_backup_records").
		Where("day_start = 0 OR day_start BETWEEN ? AND ?", start, today)
	backups := db.Model(&ConversationExportJob{}).
		Select(dayExpr+" AS day_start, 0, 0, 0, SUM(compressed_bytes), SUM(exported_records)").
		Where("s3_upload = ? AND status = ? AND finished_at BETWEEN ? AND ?", true, ConversationExportJobStatusCompleted, start, now).
		Group(dayExpr)
	// The single statement sees a consistent snapshot during job deletion.
	var volumes []ConversationDailyVolume
	if err := db.Table("(? UNION ALL ?) AS daily", saved, backups).Scan(&volumes).Error; err != nil {
		return stats, err
	}
	var copies []struct {
		DayStart                 int64
		ConversationBucketVolume `gorm:"embedded"`
	}
	if err := db.Model(&ConversationS3UploadLog{}).
		Select(dayExpr+" AS day_start, bucket, SUM(file_size) AS bytes, COUNT(*) AS objects").
		Where("status = ? AND finished_at BETWEEN ? AND ?", ConversationS3UploadStatusSucceeded, start, now).
		Group(dayExpr + ", bucket").Order("bucket ASC").Scan(&copies).Error; err != nil {
		return stats, err
	}

	zone := time.FixedZone("UTC+8", volumeUTCOffset)
	stats.Days = make([]ConversationVolumeDay, days)
	var since int64
	for _, v := range volumes {
		if v.DayStart == 0 {
			since = v.CaptureSince
			continue
		}
		row := &stats.Days[(today-v.DayStart)/volumeDaySeconds]
		row.CapturedBytes += v.CapturedBytes
		row.CapturedRecords += v.CapturedRecords
		row.BackupBytes += v.ArchivedBackupBytes
		row.BackupRecords += v.ArchivedBackupRecords
	}
	if since <= 0 {
		return ConversationDailyStats{}, fmt.Errorf("daily capture tracking has not been initialized")
	}
	stats.CaptureSince = time.Unix(since, 0).In(zone).Format(time.DateTime)
	for i := range stats.Days {
		day := today - int64(i)*volumeDaySeconds
		row := &stats.Days[i]
		row.Date = time.Unix(day, 0).In(zone).Format(time.DateOnly)
		switch {
		case day >= since:
			row.CaptureCoverage = "tracked"
		case day+volumeDaySeconds > since || row.CapturedRecords > 0:
			row.CaptureCoverage = "partial"
		default:
			row.CaptureCoverage = "unavailable"
		}
		row.Buckets = []ConversationBucketVolume{}
	}
	for _, copy := range copies {
		row := &stats.Days[(today-copy.DayStart)/volumeDaySeconds]
		row.BucketBytes += copy.Bytes
		row.BucketObjects += copy.Objects
		row.Buckets = append(row.Buckets, copy.ConversationBucketVolume)
	}
	return stats, nil
}
