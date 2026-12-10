package model

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"

	"gorm.io/gorm"
)

// This file implements PostgreSQL-only hourly range partitioning of the
// conversation_logs table for high-volume deployments. The design (see
// plan_high_volume_conversation_log.md):
//
//   - conversation_logs is created as PARTITION BY RANGE (created_at) with a
//     composite primary key (created_at, id) — PostgreSQL requires the
//     partition key to be part of every unique/primary key.
//   - A maintenance task pre-creates future hourly partitions so inserts never
//     hit an unpartitioned range (which would error).
//   - Cleanup drops whole partitions once they are older than retention AND
//     all rows meet the configured retention policy. DROP TABLE on a partition is instant, returns disk to the
//     OS immediately, and produces no dead tuples / bloat — unlike row DELETE.
//
// Everything here is a no-op unless the log database is PostgreSQL and
// partitioning is enabled in settings. SQLite/MySQL keep the normal table and
// the existing DELETE-based cleanup paths.

const conversationLogPartitionPrefix = "conversation_logs_p_"

// conversationLogPartitioningActive reports whether hourly partitioning should
// be used: PostgreSQL log DB + a dedicated store + the structural env-var
// opt-in (CONVERSATION_LOG_PARTITIONING). The flag is env-driven, not a DB
// setting, because the table must be created partitioned before DB settings
// load.
func conversationLogPartitioningActive() bool {
	if !common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return false
	}
	if !common.ConversationLogStoreConfigured {
		return false
	}
	return common.ConversationLogPartitioningEnabled
}

// ConversationLogPartitioningActive exposes the effective partitioning state to
// other packages. Callers must use this instead of the raw env flag so MySQL,
// SQLite, and non-dedicated-log deployments keep the normal row-delete paths.
func ConversationLogPartitioningActive() bool {
	return conversationLogPartitioningActive()
}

// partitionHourStart floors a Unix-second timestamp to its hourly partition
// boundary.
func partitionHourStart(ts int64) int64 {
	secs := conversation_log_setting.PartitionIntervalSeconds()
	if secs <= 0 {
		secs = 3600
	}
	return (ts / secs) * secs
}

// partitionNameForStart builds the deterministic child partition table name for
// an hour-start boundary. The boundary epoch is embedded so it can be parsed
// back without consulting pg_get_expr (avoids timezone ambiguity).
func partitionNameForStart(hourStart int64) string {
	return conversationLogPartitionPrefix + strconv.FormatInt(hourStart, 10)
}

// partitionStartFromName parses the hour-start boundary back out of a partition
// table name. Returns (start, true) on success.
func partitionStartFromName(name string) (int64, bool) {
	if !strings.HasPrefix(name, conversationLogPartitionPrefix) {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimPrefix(name, conversationLogPartitionPrefix), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// ensureConversationLogPartitionedParent creates conversation_logs as a
// partitioned parent table (if it does not already exist) and then runs
// AutoMigrate so GORM fills in every column and index from the struct. Creating
// the parent with only the partition-key/PK columns up front keeps this in sync
// with the model automatically: AutoMigrate ADDs the rest.
//
// IMPORTANT: this must run instead of a plain AutoMigrate(&ConversationLog{})
// for the partitioned path; a normal table cannot be converted to partitioned
// in place.
func ensureConversationLogPartitionedParent(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	// Create the partitioned parent only when the table does not exist yet, so
	// we never fight an existing table. If a normal table already exists, fail
	// fast: PostgreSQL cannot convert it to a partitioned parent in place, and
	// silently continuing would make cleanup/export semantics unsafe.
	if db.Migrator().HasTable("conversation_logs") {
		isPartitioned, err := conversationLogsTableIsPartitioned(db)
		if err != nil {
			return fmt.Errorf("check conversation_logs partitioned parent: %w", err)
		}
		if !isPartitioned {
			return fmt.Errorf("conversation log partitioning is enabled but existing conversation_logs is not a partitioned table; enable CONVERSATION_LOG_PARTITIONING only on a fresh dedicated PostgreSQL log database or migrate the table manually")
		}
	} else {
		// Composite PK (created_at, id); id keeps its own sequence for uniqueness.
		createSQL := `
CREATE TABLE conversation_logs (
	id BIGSERIAL NOT NULL,
	created_at BIGINT NOT NULL,
	PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at)`
		if err := db.Exec(createSQL).Error; err != nil {
			return fmt.Errorf("create partitioned conversation_logs: %w", err)
		}
	}
	// Let GORM add all remaining columns and the secondary indexes from the
	// struct tags. On an existing partitioned parent this ALTERs (adds missing
	// columns/indexes), which propagates to partitions.
	if err := db.AutoMigrate(&ConversationLog{}); err != nil {
		return fmt.Errorf("automigrate partitioned conversation_logs: %w", err)
	}
	return nil
}

// conversationLogsTableIsPartitioned reports whether conversation_logs is a
// PostgreSQL partitioned parent table. The to_regclass form avoids an error if
// the table name does not resolve, though callers usually check HasTable first.
func conversationLogsTableIsPartitioned(db *gorm.DB) (bool, error) {
	var isPartitioned bool
	err := db.Raw(`
		SELECT EXISTS (
			SELECT 1
			FROM pg_partitioned_table
			WHERE partrelid = to_regclass('conversation_logs')
		)
	`).Scan(&isPartitioned).Error
	return isPartitioned, err
}

func ensureConversationLogStartupPartitions(nowTs int64) (int, error) {
	if !conversationLogPartitioningActive() {
		return 0, nil
	}
	setting := conversation_log_setting.GetSetting()
	created, err := CreateConversationLogFuturePartitions(nowTs, setting.PartitionAheadHours)
	if err != nil {
		return created, fmt.Errorf("pre-create conversation log partitions at startup: %w", err)
	}
	return created, nil
}

// listConversationLogPartitions returns the child partition table names of
// conversation_logs (PostgreSQL).
func listConversationLogPartitions() ([]string, error) {
	var names []string
	err := LOG_DB.Raw(`
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'conversation_logs'::regclass
	`).Scan(&names).Error
	return names, err
}

// CreateConversationLogFuturePartitions pre-creates hourly partitions covering
// [now-1h, now + aheadHours] so inserts always land in an existing partition.
// Idempotent (CREATE ... IF NOT EXISTS). PostgreSQL + partitioning-enabled only.
func CreateConversationLogFuturePartitions(nowTs int64, aheadHours int) (int, error) {
	if !conversationLogPartitioningActive() {
		return 0, nil
	}
	if aheadHours < 1 {
		aheadHours = 1
	}
	secs := conversation_log_setting.PartitionIntervalSeconds()
	if secs <= 0 {
		secs = 3600
	}
	created := 0
	// Cover [now-1 interval, now + aheadHours] stepping by the partition width.
	// end uses fixed hours so changing granularity doesn't shrink the lookahead.
	start := partitionHourStart(nowTs) - secs
	end := partitionHourStart(nowTs) + int64(aheadHours)*3600
	for hourStart := start; hourStart <= end; hourStart += secs {
		name := partitionNameForStart(hourStart)
		// %q is not valid for SQL identifiers; the name is fully derived from a
		// fixed prefix + integer, so it is injection-safe by construction.
		sql := fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s PARTITION OF conversation_logs FOR VALUES FROM (%d) TO (%d)",
			name, hourStart, hourStart+secs,
		)
		if err := LOG_DB.Exec(sql).Error; err != nil {
			// On a granularity change new slots overlap still-present old-width
			// partitions; PostgreSQL rejects the overlap. Skip and continue
			// rather than abort maintenance — the old partition keeps serving
			// that window, and once it is dropped the new-width slot succeeds.
			common.SysLog(fmt.Sprintf("conversation log: skip partition %s (likely granularity overlap): %s", name, err.Error()))
			continue
		}
		created++
	}
	return created, nil
}

// These expressions recognize only the finite, integer range bounds produced by
// our PostgreSQL partition DDL. DEFAULT, MAXVALUE and unexpected expressions
// yield NULL, so a change of granularity can never advance retention eligibility.
const partitionBoundFromSQL = `substring(pg_get_expr(c.relpartbound, c.oid) from $bound$^FOR VALUES FROM \('{0,1}([0-9]+)'{0,1}\) TO \('{0,1}[0-9]+'{0,1}\)$$bound$)::bigint`
const partitionBoundToSQL = `substring(pg_get_expr(c.relpartbound, c.oid) from $bound$^FOR VALUES FROM \('{0,1}[0-9]+'{0,1}\) TO \('{0,1}([0-9]+)'{0,1}\)$$bound$)::bigint`

const maxDiscardRejectedDropsPerPass = 4

func partitionProtectedRowSQL(discardRejected bool) string {
	if discardRejected {
		// Rejection must be explicit in persisted validation state. A failed
		// upload never changes validation_status or marks the record exported.
		return "(exported_at IS NULL OR exported_at <= 0) AND (validation_status IS NULL OR validation_status NOT IN ('invalid', 'non_compliant'))"
	}
	return "(exported_at IS NULL OR exported_at <= 0)"
}

// A nil retention policy denotes size-based eviction, which never discards
// unexported rows. A non-nil policy requires a proven expired physical range.
type partitionRetentionPolicy struct {
	cutoff          int64
	discardRejected bool
}

// dropEligibleConversationLogPartition checks export completion and drops the
// partition in one transaction. Lock the parent first to match INSERT's lock
// order; a child-only lock can deadlock when DROP later needs the parent lock.
// The child lock also excludes direct writes to the partition. READ COMMITTED
// ensures the safety check sees writers that committed while locks were awaited.
func dropEligibleConversationLogPartition(ctx context.Context, name string, retention *partitionRetentionPolicy) (bool, int64, error) {
	if _, ok := partitionStartFromName(name); !ok {
		return false, 0, fmt.Errorf("invalid conversation log partition name: %q", name)
	}
	var dropped bool
	var size int64
	err := conversationLogDBWithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("LOCK TABLE ONLY conversation_logs IN ACCESS EXCLUSIVE MODE").Error; err != nil {
			return err
		}
		// Another cleanup may have removed it while we waited for the parent.
		var attached bool
		catalogSQL := `SELECT 1 FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
			WHERE i.inhparent = 'conversation_logs'::regclass AND i.inhrelid = to_regclass(?)`
		args := []any{name}
		if retention != nil {
			catalogSQL += " AND " + partitionBoundToSQL + " <= ?"
			args = append(args, retention.cutoff)
		}
		if err := tx.Raw("SELECT EXISTS("+catalogSQL+")", args...).Scan(&attached).Error; err != nil {
			return err
		}
		if !attached {
			return nil
		}
		if err := tx.Exec(fmt.Sprintf("LOCK TABLE %q IN ACCESS EXCLUSIVE MODE", name)).Error; err != nil {
			return err
		}
		var pending bool
		if err := tx.Raw(fmt.Sprintf(
			"SELECT EXISTS(SELECT 1 FROM %q WHERE %s)", name, partitionProtectedRowSQL(retention != nil && retention.discardRejected)),
		).Scan(&pending).Error; err != nil {
			return err
		}
		if pending {
			return nil
		}
		if err := tx.Raw("SELECT pg_total_relation_size(to_regclass(?))", name).Scan(&size).Error; err != nil {
			return err
		}
		if err := tx.Exec(fmt.Sprintf("DROP TABLE %q", name)).Error; err != nil {
			return err
		}
		dropped = true
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, 0, fmt.Errorf("drop partition %s: %w", name, err)
	}
	return dropped, size, nil
}

// DropExportedConversationLogPartitions drops partitions older than cutoffTs
// only when every row is exported, or explicitly rejected under the age-only
// opt-in. The legacy validation-status argument is ignored. PostgreSQL only.
func DropExportedConversationLogPartitions(ctx context.Context, cutoffTs int64, _ string) (int, error) {
	if !conversationLogPartitioningActive() {
		return 0, nil
	}
	policy := partitionRetentionPolicy{cutoff: cutoffTs, discardRejected: conversation_log_setting.GetSetting().PartitionDiscardRejected}
	var names []string
	err := conversationLogDBWithContext(ctx).Raw(`
		SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'conversation_logs'::regclass AND `+partitionBoundToSQL+` <= ?
		ORDER BY `+partitionBoundToSQL+", c.oid", policy.cutoff).Scan(&names).Error
	if err != nil {
		return 0, err
	}
	dropped := 0
	defer func() {
		if dropped > 0 {
			InvalidateConversationLogStatsCache()
		}
	}()
	for _, name := range names {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return dropped, err
			}
		}
		if _, ok := partitionStartFromName(name); !ok {
			continue
		}
		removed, _, err := dropEligibleConversationLogPartition(ctx, name, &policy)
		if err != nil {
			return dropped, err
		}
		if !removed {
			continue
		}
		dropped++
		if policy.discardRejected && dropped >= maxDiscardRejectedDropsPerPass {
			break
		}
	}
	return dropped, nil
}

// DropOldestExportedPartitionsToFitStorage is the high-watermark safety valve:
// when the table's total size exceeds maxBytes, it drops the OLDEST fully-
// exported partitions first (ignoring partition_retain_hours) until the table
// is back under maxBytes or no more droppable partitions remain. This bounds
// disk during traffic spikes that outpace the time-based retain. The same
// safety gate applies — partitions with any unexported rows are skipped, so
// unexported data is never deleted (export lag just means the watermark may not
// be reachable, which is correct: better to keep growing + alert than lose
// data). PostgreSQL + partitioning only. Returns the number dropped.
func DropOldestExportedPartitionsToFitStorage(ctx context.Context, maxBytes int64, _ string) (int, error) {
	if !conversationLogPartitioningActive() || maxBytes <= 0 {
		return 0, nil
	}
	var total int64
	// On a partitioned table the parent relation holds no data; sum the child
	// partitions' sizes for the real on-disk footprint.
	if err := LOG_DB.Raw(`
		SELECT COALESCE(SUM(pg_total_relation_size(inhrelid)), 0)
		FROM pg_inherits WHERE inhparent = 'conversation_logs'::regclass
	`).Scan(&total).Error; err != nil {
		return 0, err
	}
	if total <= maxBytes {
		return 0, nil
	}
	names, err := listConversationLogPartitions()
	if err != nil {
		return 0, err
	}
	// Oldest first.
	type part struct {
		name  string
		start int64
	}
	parts := make([]part, 0, len(names))
	for _, n := range names {
		if start, ok := partitionStartFromName(n); ok {
			parts = append(parts, part{name: n, start: start})
		}
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].start < parts[j].start })

	dropped := 0
	defer func() {
		if dropped > 0 {
			InvalidateConversationLogStatsCache()
		}
	}()
	for _, p := range parts {
		if total <= maxBytes {
			break
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return dropped, err
			}
		}
		removed, sz, err := dropEligibleConversationLogPartition(ctx, p.name, nil)
		if err != nil {
			return dropped, err
		}
		if !removed {
			continue
		}
		total -= sz
		dropped++
	}
	return dropped, nil
}

// DropOldestExportedPartitionsToFitExportedSize bounds how much already-exported
// data lingers locally. Exported partitions are already safe in S3, so when the
// on-disk size of fully-exported partitions exceeds maxBytes, the oldest are
// dropped until back under it. More aggressive than the total-size watermark
// (which also counts un-exported data). Same safety gate — only fully-exported
// partitions are considered, so unexported data is never deleted. PostgreSQL +
// partitioning only. Returns the number dropped.
func DropOldestExportedPartitionsToFitExportedSize(ctx context.Context, maxBytes int64, _ string) (int, error) {
	if !conversationLogPartitioningActive() || maxBytes <= 0 {
		return 0, nil
	}
	names, err := listConversationLogPartitions()
	if err != nil {
		return 0, err
	}
	type part struct {
		name  string
		start int64
		size  int64
	}
	exported := make([]part, 0, len(names))
	var exportedTotal int64
	for _, n := range names {
		start, ok := partitionStartFromName(n)
		if !ok {
			continue
		}
		// This is only a size estimate; the locked DROP must recheck eligibility.
		var pending bool
		if err := conversationLogDBWithContext(ctx).Raw(
			fmt.Sprintf("SELECT EXISTS(SELECT 1 FROM %q WHERE %s)", n, partitionProtectedRowSQL(false)),
		).Scan(&pending).Error; err != nil {
			return 0, fmt.Errorf("count pending-export in %s: %w", n, err)
		}
		if pending {
			continue
		}
		var sz int64
		if err := LOG_DB.Raw(fmt.Sprintf("SELECT pg_total_relation_size('%s')", n)).Scan(&sz).Error; err != nil {
			return 0, err
		}
		exported = append(exported, part{name: n, start: start, size: sz})
		exportedTotal += sz
	}
	if exportedTotal <= maxBytes {
		return 0, nil
	}
	sort.Slice(exported, func(i, j int) bool { return exported[i].start < exported[j].start })

	dropped := 0
	defer func() {
		if dropped > 0 {
			InvalidateConversationLogStatsCache()
		}
	}()
	for _, p := range exported {
		if exportedTotal <= maxBytes {
			break
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return dropped, err
			}
		}
		removed, _, err := dropEligibleConversationLogPartition(ctx, p.name, nil)
		if err != nil {
			return dropped, err
		}
		// A partition that gained unexported rows no longer belongs in the
		// fully-exported size estimate, even though it must remain on disk.
		exportedTotal -= p.size
		if removed {
			dropped++
		}
	}
	return dropped, nil
}

// ConversationLogPartitionInfo describes one physical partition for the UI:
// its time window, the three-way record breakdown, on-disk + logical size, and
// whether it is a pre-created future slot or already eligible for reclamation.
type ConversationLogPartitionInfo struct {
	Name          string `json:"name"`
	StartTs       int64  `json:"start_ts"`
	EndTs         int64  `json:"end_ts"`
	Total         int64  `json:"total"`
	ValidPending  int64  `json:"valid_pending"`  // valid & not yet exported
	ValidExported int64  `json:"valid_exported"` // valid & exported (safe in S3)
	NonCompliant  int64  `json:"non_compliant"`  // admission-rejected
	Invalid       int64  `json:"invalid"`        // structurally broken
	StorageBytes  int64  `json:"storage_bytes"`  // logical payload sum
	DiskBytes     int64  `json:"disk_bytes"`     // physical footprint incl. TOAST + indexes
	IsFuture      bool   `json:"is_future"`      // window starts in the future (pre-created)
	Droppable     bool   `json:"droppable"`      // past retention AND no protected rows under the age policy
	ReclaimAt     int64  `json:"reclaim_at"`     // earliest unix time eligible for DROP (window end + retain)
}

// ConversationLogPartitionOverview is the payload for the partition viz panel.
type ConversationLogPartitionOverview struct {
	PartitioningEnabled bool                           `json:"partitioning_enabled"`
	IntervalSeconds     int64                          `json:"interval_seconds"`
	RetainHours         int                            `json:"retain_hours"`
	Now                 int64                          `json:"now"`
	TotalDiskBytes      int64                          `json:"total_disk_bytes"`
	TotalStorageBytes   int64                          `json:"total_storage_bytes"`
	Partitions          []ConversationLogPartitionInfo `json:"partitions"`
}

// GetConversationLogPartitionStats lists every physical partition with its
// three-way record breakdown, on-disk size, and reclaim eligibility. Returns an
// overview with PartitioningEnabled=false (and no partitions) when partitioning
// is not active. PostgreSQL + partitioning only.
func GetConversationLogPartitionStats() (ConversationLogPartitionOverview, error) {
	overview := ConversationLogPartitionOverview{
		PartitioningEnabled: conversationLogPartitioningActive(),
		Now:                 common.GetTimestamp(),
		Partitions:          []ConversationLogPartitionInfo{},
	}
	if !overview.PartitioningEnabled {
		return overview, nil
	}
	secs := conversation_log_setting.PartitionIntervalSeconds()
	if secs <= 0 {
		secs = 3600
	}
	overview.IntervalSeconds = secs
	setting := conversation_log_setting.GetSetting()
	overview.RetainHours = setting.PartitionRetainHours

	// Group by the physical child, not today's configured time granularity;
	// older partitions can be wider or narrower and empty slots still exist.
	type partitionRow struct {
		Name                                                                                   string
		StartTs, EndTs                                                                         sql.NullInt64
		DiskBytes, Total, Protected, ValidPending, ValidExported, NonCompliant, Invalid, Bytes int64
	}
	var rows []partitionRow
	err := LOG_DB.Raw(`
		SELECT c.relname AS name, ` + partitionBoundFromSQL + ` AS start_ts, ` + partitionBoundToSQL + ` AS end_ts,
			pg_total_relation_size(c.oid) AS disk_bytes,
			a.total, a.protected, a.valid_pending, a.valid_exported, a.non_compliant, a.invalid, a.bytes
		FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		LEFT JOIN (
			SELECT tableoid, COUNT(*) AS total,
				COUNT(*) FILTER (WHERE ` + partitionProtectedRowSQL(setting.PartitionDiscardRejected) + `) AS protected,
				COUNT(*) FILTER (WHERE validation_status='valid' AND (exported_at <= 0 OR exported_at IS NULL)) AS valid_pending,
				COUNT(*) FILTER (WHERE validation_status='valid' AND exported_at>0) AS valid_exported,
				COUNT(*) FILTER (WHERE validation_status='non_compliant') AS non_compliant,
				COUNT(*) FILTER (WHERE validation_status NOT IN ('valid','non_compliant') OR validation_status IS NULL) AS invalid,
				SUM(storage_bytes) AS bytes
			FROM conversation_logs GROUP BY tableoid
		) a ON a.tableoid = c.oid
		WHERE i.inhparent = 'conversation_logs'::regclass`).Scan(&rows).Error
	if err != nil {
		return overview, err
	}

	now := overview.Now
	retainCutoff := now - int64(overview.RetainHours)*3600
	infos := make([]ConversationLogPartitionInfo, 0, len(rows))
	for _, r := range rows {
		start, ok := partitionStartFromName(r.Name)
		if !ok {
			continue
		}
		end := r.EndTs.Int64
		var reclaimAt int64
		if r.EndTs.Valid {
			start = r.StartTs.Int64
			reclaimAt = end + (now - retainCutoff)
		}
		infos = append(infos, ConversationLogPartitionInfo{
			Name:          r.Name,
			StartTs:       start,
			EndTs:         end,
			Total:         r.Total,
			ValidPending:  r.ValidPending,
			ValidExported: r.ValidExported,
			NonCompliant:  r.NonCompliant,
			Invalid:       r.Invalid,
			StorageBytes:  r.Bytes,
			DiskBytes:     r.DiskBytes,
			IsFuture:      start > now,
			Droppable:     r.EndTs.Valid && end <= retainCutoff && r.Protected == 0,
			ReclaimAt:     reclaimAt,
		})
		overview.TotalDiskBytes += r.DiskBytes
		overview.TotalStorageBytes += r.Bytes
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].StartTs < infos[j].StartTs })
	overview.Partitions = infos
	return overview, nil
}
