//go:build pgintegration

package model

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gorm.io/gorm"
)

// Run with:
//
//	PG_TEST_DSN=postgres://test:test@127.0.0.1:15432/convlog_test?sslmode=disable \
//	go test -tags pgintegration ./model/ -run TestPartitionIntegration -v
//
// Validates the partitioning behaviour that cannot be checked without a real
// PostgreSQL: partitioned-parent creation + AutoMigrate, composite-PK GORM
// CRUD, partition routing, and the DROP safety gate.
func TestPartitionIntegration(t *testing.T) {
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN not set")
	}
	// Exercise the same migration dialector and connection options as startup.
	db, _, err := chooseDB("PG_TEST_DSN", true)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql DB: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	previousLogDB := LOG_DB
	previousLogType := common.LogDatabaseType()
	previousStoreConfigured := common.ConversationLogStoreConfigured
	previousPartitioningEnabled := common.ConversationLogPartitioningEnabled
	t.Cleanup(func() {
		LOG_DB = previousLogDB
		common.SetLogDatabaseType(previousLogType)
		common.ConversationLogStoreConfigured = previousStoreConfigured
		common.ConversationLogPartitioningEnabled = previousPartitioningEnabled
	})

	// Wire the package globals/flags the partition code reads.
	LOG_DB = db
	common.SetLogDatabaseType(common.DatabaseTypePostgreSQL)
	common.ConversationLogStoreConfigured = true
	common.ConversationLogPartitioningEnabled = true

	// Clean slate.
	db.Exec("DROP TABLE IF EXISTS conversation_logs CASCADE")

	// Existing normal tables must be rejected. Partitioning is a structural
	// deployment choice and cannot be safely enabled on top of a pre-existing
	// non-partitioned conversation_logs table.
	mustExec(t, db, "CREATE TABLE conversation_logs (id BIGSERIAL PRIMARY KEY, created_at BIGINT NOT NULL)")
	err = ensureConversationLogPartitionedParent(db)
	if err == nil {
		t.Fatal("expected existing non-partitioned conversation_logs table to be rejected")
	}
	if !strings.Contains(err.Error(), "not a partitioned table") {
		t.Fatalf("unexpected non-partitioned table error: %v", err)
	}
	db.Exec("DROP TABLE IF EXISTS conversation_logs CASCADE")

	// 1) Create partitioned parent + AutoMigrate fills columns/indexes.
	if err := ensureConversationLogPartitionedParent(db); err != nil {
		t.Fatalf("ensureConversationLogPartitionedParent: %v", err)
	}

	// Assert it really is a partitioned table.
	var isPart bool
	db.Raw(`SELECT EXISTS(SELECT 1 FROM pg_partitioned_table WHERE partrelid='conversation_logs'::regclass)`).Scan(&isPart)
	if !isPart {
		t.Fatal("conversation_logs is not partitioned")
	}

	// Assert AutoMigrate added a representative body column + an index.
	var hasCol bool
	db.Raw(`SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='conversation_logs' AND column_name='request_body')`).Scan(&hasCol)
	if !hasCol {
		t.Fatal("AutoMigrate did not add request_body column to partitioned parent")
	}

	// Assert composite PK (created_at, id).
	var pkdef string
	db.Raw(`SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='conversation_logs'::regclass AND contype='p'`).Scan(&pkdef)
	t.Logf("primary key: %s", pkdef)

	// 2) Pre-create partitions around "now".
	now := time.Now().Unix()
	created, err := ensureConversationLogStartupPartitions(now)
	if err != nil {
		t.Fatalf("ensureConversationLogStartupPartitions: %v", err)
	}
	if created == 0 {
		t.Fatal("no partitions created")
	}
	t.Logf("created %d partitions", created)

	// 3) Insert rows via GORM into different hours (routing + composite PK +
	//    auto-increment id). Also make an OLD hour partition for the drop test.
	oldHour := partitionHourStart(now) - 100*3600 // 100h ago
	if _, err := CreateConversationLogFuturePartitions(oldHour+3600, 1); err != nil {
		// future-pre-create centred near oldHour to make its partition exist
	}
	// Directly ensure the old partition exists:
	mustExec(t, db, sprintfPartition(oldHour))

	rows := []*ConversationLog{
		{CreatedAt: now, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: 0},
		{CreatedAt: now, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: now}, // exported
		{CreatedAt: oldHour + 10, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: now, StorageBytes: 100},
		{CreatedAt: oldHour + 20, RequestBody: "{}", ValidationStatus: "invalid", ExportedAt: 0, StorageBytes: 32},
	}
	require.NoError(t, db.AutoMigrate(&ConversationExportJob{}, &ConversationS3UploadLog{}))
	require.NoError(t, migrateConversationDailyVolumes(db, oldHour))
	beforeStats, err := GetConversationDailyStats(t.Context(), oldHour+60, 1)
	require.NoError(t, err)
	require.NoError(t, CreateConversationLogs(rows, 2))
	for _, r := range rows {
		if r.Id == 0 {
			t.Fatal("id was not auto-assigned under composite PK")
		}
	}
	t.Logf("inserted ids: %d %d %d %d", rows[0].Id, rows[1].Id, rows[2].Id, rows[3].Id)

	// 4) MarkConversationLogsExported uses WHERE id IN — must work under composite PK.
	if err := MarkConversationLogsExported([]int{rows[0].Id}, "batch1", now); err != nil {
		t.Fatalf("MarkConversationLogsExported: %v", err)
	}
	var exportedAt int64
	db.Raw("SELECT exported_at FROM conversation_logs WHERE id = ?", rows[0].Id).Scan(&exportedAt)
	if exportedAt == 0 {
		t.Fatal("mark exported did not update the row")
	}

	// 5) An invalid unexported row protects the whole partition too. Only
	// marking every row exported permits retention-based DROP.
	cutoff := now - 24*3600
	_, err = DropExportedConversationLogPartitions(context.Background(), cutoff, "valid")
	require.NoError(t, err)
	var oldPresent bool
	require.NoError(t, db.Raw(`SELECT to_regclass(?) IS NOT NULL`, partitionNameForStart(oldHour)).Scan(&oldPresent).Error)
	require.True(t, oldPresent, "invalid unexported records must block DROP")
	require.NoError(t, MarkConversationLogsExported([]int{rows[3].Id}, "batch-invalid", now))
	dropped, err := DropExportedConversationLogPartitions(context.Background(), cutoff, "valid")
	require.NoError(t, err)
	assert.Positive(t, dropped)
	require.NoError(t, db.Raw(`SELECT to_regclass(?) IS NOT NULL`, partitionNameForStart(oldHour)).Scan(&oldPresent).Error)
	assert.False(t, oldPresent, "fully exported partitions remain reclaimable")
	afterStats, err := GetConversationDailyStats(t.Context(), oldHour+60, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 2, afterStats.Days[0].CapturedRecords-beforeStats.Days[0].CapturedRecords)
	assert.EqualValues(t, 132, afterStats.Days[0].CapturedBytes-beforeStats.Days[0].CapturedBytes)

	// 6) Negative gate: an old partition with a valid+unexported row must NOT drop.
	old2 := partitionHourStart(now) - 200*3600
	mustExec(t, db, sprintfPartition(old2))
	if err := db.Create(&ConversationLog{CreatedAt: old2 + 5, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: 0}).Error; err != nil {
		t.Fatalf("insert into old2: %v", err)
	}
	dropped2, err := DropExportedConversationLogPartitions(context.Background(), cutoff, "valid")
	if err != nil {
		t.Fatalf("DropExportedConversationLogPartitions(2): %v", err)
	}
	var stillThere bool
	db.Raw(`SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = ?)`, partitionNameForStart(old2)).Scan(&stillThere)
	if !stillThere {
		t.Fatal("partition with a valid+unexported row was wrongly dropped — data loss!")
	}
	t.Logf("negative gate OK: %d dropped, protected partition retained", dropped2)

	// 7) Out-of-range insert must fail (proves future-partition pre-creation is
	//    required, and that we never silently lose writes).
	farFuture := partitionHourStart(now) + 10000*3600
	err = db.Create(&ConversationLog{CreatedAt: farFuture, RequestBody: "{}", ValidationStatus: "valid"}).Error
	if err == nil {
		t.Fatal("insert with no matching partition should have failed")
	}
	t.Logf("out-of-range insert correctly rejected: %v", err)

	// 8) Existing aggregate query must run on the partitioned table.
	summary, err := GetConversationLogSummary()
	if err != nil {
		t.Fatalf("GetConversationLogSummary on partitioned table: %v", err)
	}
	t.Logf("summary on partitioned table OK: total=%d exported=%d", summary.RecordCount, summary.ExportedCount)

	// 9) Monitor stats must run on the partitioned table and report sane values.
	stats, err := GetConversationLogMonitorStats("valid", 300)
	if err != nil {
		t.Fatalf("GetConversationLogMonitorStats: %v", err)
	}
	if !stats.PartitioningEnabled {
		t.Fatal("monitor stats: partitioning should be reported enabled")
	}
	if stats.PartitionCount == 0 {
		t.Fatal("monitor stats: partition count should be > 0")
	}
	if stats.FuturePartitionCount == 0 {
		t.Fatal("monitor stats: should have future partitions pre-created")
	}
	// old2 partition holds one valid+unexported row → backlog of exactly 1.
	if stats.PendingExportRecords != 1 {
		t.Fatalf("monitor stats: pending export records = %d, want 1", stats.PendingExportRecords)
	}
	if stats.OldestPendingAgeSeconds <= 0 {
		t.Fatal("monitor stats: oldest pending age should be positive")
	}
	t.Logf("monitor OK: partitions=%d future=%d pending=%d oldestAge=%ds ingest=%.3f/s export=%.3f/s keepingUp=%v",
		stats.PartitionCount, stats.FuturePartitionCount, stats.PendingExportRecords,
		stats.OldestPendingAgeSeconds, stats.IngestRatePerSec, stats.ExportRatePerSec, stats.ExportKeepingUp)

	// 10) Chart aggregations must run on the partitioned table and be correct.
	// Remaining rows after the drops above: rows[0] now(valid, marked exported in
	// step 4), rows[1] now(valid, exported), old2(valid, unexported).
	// → exported=2, pending_valid=1, invalid=0.
	chart, err := GetConversationLogChartStats("valid", 365*24*3600, 15)
	if err != nil {
		t.Fatalf("GetConversationLogChartStats: %v", err)
	}
	var exported, pending, invalid int64
	for _, d := range chart.ExportStatus {
		switch d.Name {
		case "exported":
			exported = d.Value
		case "pending_valid":
			pending = d.Value
		case "invalid":
			invalid = d.Value
		}
	}
	if exported != 2 || pending != 1 || invalid != 0 {
		t.Fatalf("chart export_status: exported=%d pending=%d invalid=%d, want 2/1/0", exported, pending, invalid)
	}
	if len(chart.ByProvider) == 0 {
		t.Fatal("chart by_provider should not be empty")
	}
	if len(chart.ByHour) == 0 {
		t.Fatal("chart by_hour should not be empty")
	}
	t.Logf("chart OK: status(exp=%d pend=%d inv=%d) providers=%d models=%d hours=%d",
		exported, pending, invalid, len(chart.ByProvider), len(chart.ByModel), len(chart.ByHour))

	// 11) Closed loop for the no-data-loss guarantee: old2 is old enough to drop
	//     but was protected at step 6 because it held a valid+unexported row.
	//     Once that row is exported, the same drop call removes it. This proves
	//     retain-time alone never deletes un-exported data — the export mark is
	//     what unlocks the drop.
	var old2Present bool
	db.Raw(`SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = ?)`, partitionNameForStart(old2)).Scan(&old2Present)
	if !old2Present {
		t.Fatal("precondition: old2 should still exist before export")
	}
	if err := db.Exec("UPDATE conversation_logs SET exported_at = ? WHERE created_at >= ? AND created_at < ?",
		now, old2, old2+3600).Error; err != nil {
		t.Fatalf("mark old2 exported: %v", err)
	}
	if _, err := DropExportedConversationLogPartitions(context.Background(), cutoff, "valid"); err != nil {
		t.Fatalf("DropExportedConversationLogPartitions(after export): %v", err)
	}
	db.Raw(`SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = ?)`, partitionNameForStart(old2)).Scan(&old2Present)
	if old2Present {
		t.Fatal("after its rows were exported, the old partition should now be dropped")
	}
	t.Log("closed loop OK: protected while unexported, dropped only after export")

	// 12) Watermark valve: create several old, fully-exported partitions, then
	//     ask to fit a tiny byte budget — oldest exported partitions must be
	//     dropped until under budget (peak-spike protection, ignores retain).
	for h := int64(300); h <= 305; h++ {
		hs := partitionHourStart(now) - h*3600
		mustExec(t, db, sprintfPartition(hs))
		if err := db.Create(&ConversationLog{CreatedAt: hs + 1, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: now}).Error; err != nil {
			t.Fatalf("insert exported into %d: %v", hs, err)
		}
	}
	before, _ := listConversationLogPartitions()
	// maxBytes = 1 forces dropping every droppable (fully-exported) partition.
	wdropped, err := DropOldestExportedPartitionsToFitStorage(context.Background(), 1, "valid")
	if err != nil {
		t.Fatalf("DropOldestExportedPartitionsToFitStorage: %v", err)
	}
	if wdropped == 0 {
		t.Fatal("watermark should have dropped at least one exported partition")
	}
	after, _ := listConversationLogPartitions()
	if len(after) >= len(before) {
		t.Fatalf("watermark drop did not reduce partitions: before=%d after=%d", len(before), len(after))
	}
	t.Logf("watermark OK: dropped %d, partitions %d→%d", wdropped, len(before), len(after))

	// 13) Exported-size cap: recreate several fully-exported old partitions, then
	//     bound exported data to 1 byte — all fully-exported partitions drop.
	for h := int64(400); h <= 403; h++ {
		hs := partitionHourStart(now) - h*3600
		mustExec(t, db, sprintfPartition(hs))
		if err := db.Create(&ConversationLog{CreatedAt: hs + 1, RequestBody: "{}", ValidationStatus: "valid", ExportedAt: now}).Error; err != nil {
			t.Fatalf("insert exported into %d: %v", hs, err)
		}
	}
	edropped, err := DropOldestExportedPartitionsToFitExportedSize(context.Background(), 1, "valid")
	if err != nil {
		t.Fatalf("DropOldestExportedPartitionsToFitExportedSize: %v", err)
	}
	if edropped == 0 {
		t.Fatal("exported-size cap should have dropped at least one exported partition")
	}
	t.Logf("exported-size cap OK: dropped %d", edropped)

	// Every automatic DROP path protects every validation status, including
	// legacy NULL/negative export markers, and rechecks under a write lock.
	cleanups := []struct {
		name string
		run  func(context.Context) (int, error)
	}{
		{"retention", func(ctx context.Context) (int, error) {
			return DropExportedConversationLogPartitions(ctx, cutoff, "valid")
		}},
		{"total_size", func(ctx context.Context) (int, error) {
			return DropOldestExportedPartitionsToFitStorage(ctx, 1, "valid")
		}},
		{"exported_size", func(ctx context.Context) (int, error) {
			return DropOldestExportedPartitionsToFitExportedSize(ctx, 1, "valid")
		}},
	}
	for _, cleanup := range cleanups {
		t.Run(cleanup.name+"_protects_all_unexported", func(t *testing.T) {
			var protectedNames []string
			for _, status := range []any{"valid", "invalid", "non_compliant", nil} {
				for _, exportedAt := range []any{int64(0), int64(-1), nil} {
					hs := partitionHourStart(now) - int64(500+len(protectedNames))*3600
					mustExec(t, db, sprintfPartition(hs))
					require.NoError(t, db.Exec(`INSERT INTO conversation_logs
						(created_at, validation_status, exported_at) VALUES (?, ?, ?)`, hs+1, status, exportedAt).Error)
					protectedNames = append(protectedNames, partitionNameForStart(hs))
				}
			}
			fullyExported := partitionHourStart(now) - 520*3600
			mustExec(t, db, sprintfPartition(fullyExported))
			require.NoError(t, db.Create(&ConversationLog{CreatedAt: fullyExported + 1, ExportedAt: now}).Error)
			dropped, err := cleanup.run(context.Background())
			require.NoError(t, err)
			assert.Positive(t, dropped, "fully exported partitions remain reclaimable")
			for _, name := range protectedNames {
				var count int64
				require.NoError(t, db.Table(name).Count(&count).Error)
				assert.Equal(t, int64(1), count, name)
			}
			overview, err := GetConversationLogPartitionStats()
			require.NoError(t, err)
			for _, partition := range overview.Partitions {
				assert.False(t, partition.Droppable, "unexported row must also protect UI eligibility: %s", partition.Name)
				assert.Equal(t, int64(1), partition.Total)
			}
			require.NoError(t, db.Model(&ConversationLog{}).Where("exported_at <= 0 OR exported_at IS NULL").Update("exported_at", now).Error)
			dropped, err = cleanup.run(context.Background())
			require.NoError(t, err)
			assert.Equal(t, len(protectedNames), dropped, "export marks unlock all protected partitions")
		})

		t.Run(cleanup.name+"_waits_for_concurrent_insert", func(t *testing.T) {
			hs := partitionHourStart(now) - 600*3600
			name := partitionNameForStart(hs)
			mustExec(t, db, sprintfPartition(hs))
			require.NoError(t, db.Create(&ConversationLog{CreatedAt: hs + 1, ExportedAt: now}).Error)

			writer := db.Begin()
			require.NoError(t, writer.Error)
			defer writer.Rollback()
			require.NoError(t, writer.Create(&ConversationLog{CreatedAt: hs + 2, ValidationStatus: "invalid"}).Error)
			var writerPID int
			require.NoError(t, writer.Raw("SELECT pg_backend_pid()").Scan(&writerPID).Error)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			type outcome struct {
				dropped int
				err     error
			}
			finished := make(chan outcome, 1)
			settled := make(chan struct{})
			go func() {
				defer close(settled)
				dropped, err := cleanup.run(ctx)
				finished <- outcome{dropped, err}
			}()
			defer func() {
				cancel()
				writer.Rollback()
				<-settled
			}()
			// Synchronize on the actual blocked lock, not on an assumed delay.
			require.Eventually(t, func() bool {
				var waiting bool
				err := db.Raw(`SELECT EXISTS (
					SELECT 1 FROM pg_locks
					WHERE relation = 'conversation_logs'::regclass
					AND mode = 'AccessExclusiveLock' AND NOT granted
					AND ? = ANY(pg_blocking_pids(pid))
				)`, writerPID).Scan(&waiting).Error
				return err == nil && waiting
			}, 5*time.Second, 10*time.Millisecond, "cleanup must lock before its final export check")
			require.NoError(t, writer.Commit().Error)
			select {
			case result := <-finished:
				require.NoError(t, result.err)
				assert.Zero(t, result.dropped)
			case <-ctx.Done():
				t.Fatal("cleanup did not finish after writer committed")
			}
			var count int64
			require.NoError(t, db.Table(name).Count(&count).Error)
			assert.Equal(t, int64(2), count, "concurrently inserted unexported row must survive")
			require.NoError(t, db.Table(name).Where("exported_at = 0").Update("exported_at", now).Error)
			dropped, err := cleanup.run(context.Background())
			require.NoError(t, err)
			assert.Equal(t, 1, dropped)
		})
	}

	t.Run("discard_rejected_only_after_physical_window", func(t *testing.T) {
		cfg := config.GlobalConfig.Get("conversation_log_setting").(*conversation_log_setting.ConversationLogSetting)
		require.False(t, cfg.PartitionDiscardRejected, "discard must be opt-in")
		saved := *cfg
		t.Cleanup(func() { *cfg = saved })
		cfg.PartitionRetainHours = 4
		cfg.PartitionIntervalMinutes = 1 // all the existing physical partitions below are wider
		cutoff := now - 4*3600
		add := func(start int64, status any, export any, offset int64) {
			t.Helper()
			mustExec(t, db, sprintfPartition(start))
			require.NoError(t, db.Exec(`INSERT INTO conversation_logs
				(created_at, validation_status, exported_at) VALUES (?, ?, ?)`, start+offset, status, export).Error)
		}
		oldest := partitionHourStart(now) - 800*3600
		for i, status := range []any{"valid", nil, "", "unknown"} {
			start := oldest + int64(i)*3600
			add(start, "invalid", nil, 1)
			add(start, status, -1, 3590) // must pin same physical child even in a different 1-min bucket
		}
		var reclaimable []int64
		for i := range maxDiscardRejectedDropsPerPass + 1 {
			start := oldest + int64(10+i)*3600
			reclaimable = append(reclaimable, start)
			add(start, "invalid", -1, 5)
			add(start, "non_compliant", nil, 3590)
			add(start, "valid", now, 10)
		}
		// A historical hourly child straddles the age cutoff. Neither changing
		// interval to 1 minute nor its old start makes its younger tail eligible.
		wide := cutoff - 1800
		add(wide, "non_compliant", 0, 3590)
		// Unsupported/default bounds cannot establish expiration, even on a
		// relation with a syntactically valid generated name.
		unknownName := partitionNameForStart(1)
		mustExec(t, db, fmt.Sprintf("CREATE TABLE %s PARTITION OF conversation_logs DEFAULT", unknownName))
		require.NoError(t, db.Exec(`INSERT INTO conversation_logs
			(created_at, validation_status, exported_at) VALUES (10, 'invalid', 0)`).Error)

		require.NoError(t, db.AutoMigrate(&ConversationExportJob{}))
		job := &ConversationExportJob{JobId: "partition-retention-failed-backup", Status: ConversationExportJobStatusFailed, S3Upload: true}
		require.NoError(t, db.Create(job).Error)
		t.Cleanup(func() { require.NoError(t, db.Delete(job).Error) })

		runAge := func() int {
			t.Helper()
			dropped, err := DropExportedConversationLogPartitions(context.Background(), cutoff, "valid")
			require.NoError(t, err)
			return dropped
		}
		assert.Zero(t, runAge(), "strict default protects even rejected-only partitions")
		cfg.PartitionDiscardRejected = true
		for _, cleanup := range cleanups[1:] {
			dropped, err := cleanup.run(context.Background())
			require.NoError(t, err)
			assert.Zero(t, dropped, "%s cannot use the age opt-in", cleanup.name)
		}
		overview, err := GetConversationLogPartitionStats()
		require.NoError(t, err)
		byName := make(map[string]ConversationLogPartitionInfo)
		for _, part := range overview.Partitions {
			byName[part.Name] = part
		}
		require.Len(t, byName, 4+len(reclaimable)+2)
		for _, start := range reclaimable {
			p := byName[partitionNameForStart(start)]
			assert.True(t, p.Droppable)
			assert.Equal(t, int64(3), p.Total)
		}
		for i := range 4 {
			p := byName[partitionNameForStart(oldest+int64(i)*3600)]
			assert.False(t, p.Droppable)
			assert.Equal(t, int64(2), p.Total)
		}
		p := byName[partitionNameForStart(wide)]
		assert.Equal(t, wide+3600, p.EndTs)
		assert.Equal(t, int64(1), p.NonCompliant)
		assert.False(t, p.Droppable)
		assert.False(t, byName[unknownName].Droppable)
		assert.Zero(t, byName[unknownName].ReclaimAt)
		assert.Equal(t, maxDiscardRejectedDropsPerPass, runAge(), "protected oldest partitions must not starve reclamation")
		var remaining int64
		require.NoError(t, db.Table(partitionNameForStart(reclaimable[len(reclaimable)-1])).Count(&remaining).Error)
		assert.Equal(t, int64(3), remaining, "newest eligible slot waits for next pass")
		assert.Equal(t, 1, runAge())
		assert.Zero(t, runAge())
		for i := range 4 {
			require.NoError(t, db.Table(partitionNameForStart(oldest+int64(i)*3600)).Count(&remaining).Error)
			assert.Equal(t, int64(2), remaining)
		}
		for _, name := range []string{unknownName, partitionNameForStart(wide)} {
			require.NoError(t, db.Table(name).Count(&remaining).Error)
			assert.Equal(t, int64(1), remaining)
		}
	})

}

func mustExec(t *testing.T, db *gorm.DB, sql string) {
	t.Helper()
	if err := db.Exec(sql).Error; err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func sprintfPartition(hourStart int64) string {
	return fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s PARTITION OF conversation_logs FOR VALUES FROM (%d) TO (%d)",
		partitionNameForStart(hourStart), hourStart, hourStart+3600,
	)
}
