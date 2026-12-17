package model

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestMigrateConversationS3UploadLogColumnsBackfillsLegacyETag(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.Exec(`
		CREATE TABLE conversation_s3_upload_logs (
			id integer primary key,
			e_tag text default ''
		)
	`).Error)
	require.NoError(t, db.Exec("INSERT INTO conversation_s3_upload_logs (id, e_tag) VALUES (1, 'legacy-etag')").Error)
	require.NoError(t, db.AutoMigrate(&ConversationS3UploadLog{}))
	require.NoError(t, db.Exec("INSERT INTO conversation_s3_upload_logs (id, e_tag, etag) VALUES (2, 'older-etag', 'current-etag')").Error)
	for range 2 {
		require.NoError(t, migrateConversationS3UploadLogColumns(db))
	}

	require.True(t, db.Migrator().HasColumn(&ConversationS3UploadLog{}, "etag"))
	var etag string
	require.NoError(t, db.Raw("SELECT etag FROM conversation_s3_upload_logs WHERE id = 1").Scan(&etag).Error)
	require.Equal(t, "legacy-etag", etag)
	require.NoError(t, db.Raw("SELECT etag FROM conversation_s3_upload_logs WHERE id = 2").Scan(&etag).Error)
	assert.Equal(t, "current-etag", etag)
}

func TestConversationLogStoreMigrationPreservesData(t *testing.T) {
	for _, dialect := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(dialect), func(t *testing.T) {
			for _, existing := range []bool{false, true} {
				name := "fresh"
				if existing {
					name = "existing"
				}
				t.Run(name, func(t *testing.T) {
					mainDB, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
					require.NoError(t, err)
					mainSQL, err := mainDB.DB()
					require.NoError(t, err)
					mainSQL.SetMaxOpenConns(1)
					t.Cleanup(func() { _ = mainSQL.Close() })

					logDB := conversationMigrationTestDB(t, dialect)
					var version string
					versionSQL := "SELECT version()"
					if dialect == common.DatabaseTypeSQLite {
						versionSQL = "SELECT sqlite_version()"
					}
					require.NoError(t, logDB.Raw(versionSQL).Scan(&version).Error)
					t.Logf("%s %s", dialect, version)

					previousDB, previousLogDB := DB, LOG_DB
					previousMainType, previousLogType := common.MainDatabaseType(), common.LogDatabaseType()
					previousStoreConfigured := common.ConversationLogStoreConfigured
					previousPartitioningEnabled := common.ConversationLogPartitioningEnabled
					DB, LOG_DB = mainDB, logDB
					common.SetDatabaseTypes(common.DatabaseTypeSQLite, dialect)
					common.ConversationLogStoreConfigured = true
					// An accidental partition flag must not change non-PG migration paths.
					// PostgreSQL partition behavior has its own integration test.
					common.ConversationLogPartitioningEnabled = dialect != common.DatabaseTypePostgreSQL
					initCol()
					t.Cleanup(func() {
						DB, LOG_DB = previousDB, previousLogDB
						common.SetDatabaseTypes(previousMainType, previousLogType)
						common.ConversationLogStoreConfigured = previousStoreConfigured
						common.ConversationLogPartitioningEnabled = previousPartitioningEnabled
						initCol()
					})

					if existing {
						// Reproduce the pre-daily-stats schema without finish-time indexes
						// or the permanent capture counters.
						require.NoError(t, logDB.AutoMigrate(&ConversationLog{}, &ConversationExportJob{}, &ConversationS3UploadLog{}))
						require.NoError(t, logDB.Migrator().DropIndex(&ConversationExportJob{}, "idx_conversation_export_jobs_finished_at"))
						require.NoError(t, logDB.Migrator().DropIndex(&ConversationS3UploadLog{}, "idx_conversation_s3_upload_logs_finished_at"))
					} else {
						require.False(t, logDB.Migrator().HasTable(&ConversationLog{}))
						require.NoError(t, migrateLOGDB())
					}

					conversation := ConversationLog{
						Id: 17, CreatedAt: 1700000000, RequestId: "request-preserved",
						UserId: 23, Username: "test-user", ChannelId: 4, Group: "default",
						ModelName: "test-model", SessionId: "session-preserved", Provider: "openai",
						RequestBody:      `{"model":"test-model","input":[{"role":"user","content":"保留请求"}]}`,
						ResponseBody:     `{"id":"response-preserved","output":[{"type":"message","content":[{"type":"output_text","text":"保留响应"}]}]}`,
						ValidationStatus: "valid", StorageBytes: 512, ExportedAt: 1700000100, ExportBatchId: "batch-preserved",
					}
					job := ConversationExportJob{
						Id: 9, JobId: "job-preserved", CreatedAt: 1700000000, UpdatedAt: 1700000100,
						Mode: "api_hijack_jsonl", FilterJSON: `{"provider":"openai"}`,
						Status: ConversationExportJobStatusCompleted, ExportedRecords: 1, FinishedAt: 1700000100, CompressedBytes: 256,
						ShardCount: 1, S3Upload: true, LimitRecords: 10000,
						ManifestPath: "exports/job-preserved/manifest.json", BatchId: "batch-preserved",
					}
					upload := ConversationS3UploadLog{
						Id: 5, JobId: job.JobId, CreatedAt: 1700000000, UpdatedAt: 1700000100,
						Status: ConversationS3UploadStatusSucceeded, Bucket: "test-bucket", FinishedAt: 1700000100,
						ObjectKey: "archive/shard.jsonl.gz", FileSize: 256, ContentSHA256: "content-digest", ETag: "etag-preserved",
					}
					require.NoError(t, logDB.Create(&conversation).Error)
					require.NoError(t, CreateConversationExportJob(&job))
					require.NoError(t, CreateConversationS3UploadLog(&upload))

					for range 2 {
						require.NoError(t, migrateLOGDB())
						storedConversation, err := GetConversationLogByID(conversation.Id)
						require.NoError(t, err)
						assert.Equal(t, conversation, *storedConversation)
						storedJob, err := GetConversationExportJobByJobID(job.JobId)
						require.NoError(t, err)
						assert.Equal(t, job, *storedJob)
						uploads, total, err := ListConversationS3UploadLogs(0, 10, job.JobId)
						require.NoError(t, err)
						require.Len(t, uploads, 1)
						assert.EqualValues(t, 1, total)
						assert.Equal(t, upload, *uploads[0])
						assert.True(t, logDB.Migrator().HasIndex(&ConversationLog{}, "idx_conversation_logs_session_created_id"))
						assert.True(t, logDB.Migrator().HasIndex(&ConversationExportJob{}, "idx_conversation_export_jobs_job_id"))
						assert.True(t, logDB.Migrator().HasIndex(&ConversationExportJob{}, "idx_conversation_export_jobs_finished_at"))
						assert.True(t, logDB.Migrator().HasIndex(&ConversationS3UploadLog{}, "idx_conversation_s3_upload_logs_finished_at"))
						assert.True(t, logDB.Migrator().HasTable(&ConversationDailyVolume{}))
						require.True(t, logDB.Migrator().HasIndex(&ConversationSFTPItem{}, "uidx_csftp_request"))
						require.True(t, logDB.Migrator().HasTable(&ConversationSFTPReject{}))
						require.True(t, logDB.Migrator().HasTable(&ConversationSFTPBatch{}))
						assert.False(t, mainDB.Migrator().HasTable(&ConversationSFTPItem{}))
						stats, err := GetConversationDailyStats(t.Context(), 1700000200, 1)
						require.NoError(t, err)
						require.Len(t, stats.Days, 1)
						assert.Equal(t, "unavailable", stats.Days[0].CaptureCoverage)
						assert.EqualValues(t, 256, stats.Days[0].BackupBytes)
						assert.EqualValues(t, 256, stats.Days[0].BucketBytes)
						assert.True(t, logDB.Migrator().HasTable(&AuditLog{}), "upstream audit logs must still migrate")
						assert.True(t, logDB.Migrator().HasTable(&Log{}), "upstream usage logs must still migrate")
						assert.False(t, mainDB.Migrator().HasTable(&ConversationLog{}), "dedicated log migration must not write into the primary DB")
					}
					duplicate := job
					duplicate.Id = 0
					require.Error(t, CreateConversationExportJob(&duplicate), "export job IDs must remain unique after repeated migration")
				})
			}
		})
	}
}

func TestConversationDailyStats(t *testing.T) {
	// Beijing midnight, independent of the database server or browser timezone.
	today := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC).Unix()
	for _, dialect := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(dialect), func(t *testing.T) {
			db := conversationMigrationTestDB(t, dialect)
			previousDB, previousType := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(dialect)
			t.Cleanup(func() {
				LOG_DB = previousDB
				common.SetLogDatabaseType(previousType)
				InvalidateConversationLogStatsCache()
			})
			require.NoError(t, db.AutoMigrate(&ConversationLog{}, &ConversationExportJob{}, &ConversationS3UploadLog{}))
			require.NoError(t, migrateConversationDailyVolumes(db, today-3600))
			require.NoError(t, CreateConversationLogs([]*ConversationLog{
				{CreatedAt: today, StorageBytes: 2048, ValidationStatus: "valid"},
				{CreatedAt: today - 1, StorageBytes: 111},
				{CreatedAt: today + 1, StorageBytes: 400, ValidationStatus: "invalid"},
			}, 2))
			require.NoError(t, CreateConversationLog(&ConversationLog{CreatedAt: today + 2, StorageBytes: 52}))
			// A later batch insert fails: neither its earlier rows nor counters survive.
			require.Error(t, CreateConversationLogs([]*ConversationLog{
				{Id: 99, CreatedAt: today, StorageBytes: 99},
				{Id: 99, CreatedAt: today, StorageBytes: 99},
			}, 1))
			var count int64
			require.NoError(t, db.Model(&ConversationLog{}).Count(&count).Error)
			require.EqualValues(t, 4, count)
			require.NoError(t, db.Where("id > 0").Delete(&ConversationLog{}).Error)
			require.NoError(t, migrateConversationDailyVolumes(db, today+123))
			for _, job := range []ConversationExportJob{
				{JobId: "fanout", CreatedAt: today - 10, FinishedAt: today, S3Upload: true, Status: "completed", CompressedBytes: 800, ExportedRecords: 5},
				{JobId: "second", FinishedAt: today + 1, S3Upload: true, Status: "completed", CompressedBytes: 100, ExportedRecords: 1},
				{JobId: "local", FinishedAt: today, Status: "completed", CompressedBytes: 1000, ExportedRecords: 99},
				{JobId: "partial", FinishedAt: today + 10, S3Upload: true, Status: "failed", CompressedBytes: 300, ExportedRecords: 2},
				{JobId: "running", S3Upload: true, Status: "running", CompressedBytes: 100, ExportedRecords: 1},
			} {
				require.NoError(t, CreateConversationExportJob(&job))
			}
			for _, log := range []ConversationS3UploadLog{
				{JobId: "fanout", Bucket: "a", FileSize: 800, Status: "succeeded", FinishedAt: today - 1},
				{JobId: "fanout", Bucket: "b", FileSize: 800, Status: "succeeded", FinishedAt: today},
				{JobId: "second", Bucket: "b", FileSize: 100, Status: "succeeded", FinishedAt: today + 1},
				{JobId: "partial", Bucket: "b", FileSize: 300, Status: "failed", FinishedAt: today + 7},
				{JobId: "partial", Bucket: "a", FileSize: 300, Status: "succeeded", FinishedAt: today + 6},
				{JobId: "running", Bucket: "a", FileSize: 100, Status: "uploading"},
			} {
				require.NoError(t, CreateConversationS3UploadLog(&log))
			}
			stats, err := GetConversationDailyStats(t.Context(), today+20, 3)
			require.NoError(t, err)
			require.Equal(t, "2026-12-12 23:00:00", stats.CaptureSince)
			require.Len(t, stats.Days, 3)
			assert.Equal(t, ConversationVolumeDay{
				Date: "2026-12-13", CaptureCoverage: "tracked", CapturedRecords: 3, CapturedBytes: 2500,
				BackupRecords: 6, BackupBytes: 900, BucketObjects: 3, BucketBytes: 1200,
				Buckets: []ConversationBucketVolume{{Bucket: "a", Bytes: 300, Objects: 1}, {Bucket: "b", Bytes: 900, Objects: 2}},
			}, stats.Days[0])
			assert.Equal(t, ConversationVolumeDay{
				Date: "2026-12-12", CaptureCoverage: "partial", CapturedRecords: 1, CapturedBytes: 111,
				BucketObjects: 1, BucketBytes: 800, Buckets: []ConversationBucketVolume{{Bucket: "a", Bytes: 800, Objects: 1}},
			}, stats.Days[1])
			assert.Equal(t, ConversationVolumeDay{Date: "2026-12-11", CaptureCoverage: "unavailable", Buckets: []ConversationBucketVolume{}}, stats.Days[2])
			require.Error(t, DeleteConversationExportJob("running"))
			running, err := GetConversationExportJobByJobID("running")
			require.NoError(t, err)
			assert.Equal(t, ConversationExportJobStatusRunning, running.Status)
			for _, id := range []string{"fanout", "fanout", "partial", "local", "second"} {
				require.NoError(t, DeleteConversationExportJob(id))
				after, err := GetConversationDailyStats(t.Context(), today+20, 3)
				require.NoError(t, err)
				assert.Equal(t, stats, after)
			}
			empty, err := GetConversationDailyStats(t.Context(), today+86400, 0)
			require.NoError(t, err)
			require.Len(t, empty.Days, 7)
			assert.Equal(t, ConversationVolumeDay{Date: "2026-12-14", CaptureCoverage: "tracked", Buckets: []ConversationBucketVolume{}}, empty.Days[0])
			bounded, err := GetConversationDailyStats(t.Context(), today+86400, 9999)
			require.NoError(t, err)
			assert.Len(t, bounded.Days, 30)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = GetConversationDailyStats(ctx, today+20, 7)
			require.ErrorIs(t, err, context.Canceled)

			// Counter failures must roll back both job deletion and new
			// source inserts so a writer retry cannot duplicate records.
			require.NoError(t, db.Migrator().DropTable(&ConversationDailyVolume{}))
			require.NoError(t, CreateConversationExportJob(&ConversationExportJob{
				JobId: "keep-on-error", FinishedAt: today, S3Upload: true, Status: ConversationExportJobStatusCompleted, CompressedBytes: 120,
			}))
			require.Error(t, DeleteConversationExportJob("keep-on-error"))
			kept, err := GetConversationExportJobByJobID("keep-on-error")
			require.NoError(t, err)
			assert.EqualValues(t, 120, kept.CompressedBytes)
			require.Error(t, CreateConversationLog(&ConversationLog{CreatedAt: today, StorageBytes: 42}))
			require.NoError(t, db.Model(&ConversationLog{}).Count(&count).Error)
			assert.Zero(t, count)
		})
	}
}

// Every non-SQLite case creates its own schema/database inside the explicitly
// configured test server. No existing table in TEST_*_DSN is modified.
func conversationMigrationTestDB(t *testing.T, dialect common.DatabaseType) *gorm.DB {
	t.Helper()
	var db *gorm.DB
	var err error
	if dialect == common.DatabaseTypeSQLite {
		db, err = gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	} else {
		env := "TEST_MYSQL_DSN"
		if dialect == common.DatabaseTypePostgreSQL {
			env = "TEST_POSTGRES_DSN"
		}
		if os.Getenv(env) == "" {
			t.Skip(env + " is not configured")
		}
		db, _, err = chooseDB(env, true)
	}
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if dialect == common.DatabaseTypeSQLite {
		return db
	}
	schemaName := fmt.Sprintf("conversation_migration_%d", time.Now().UnixNano())
	if dialect == common.DatabaseTypeMySQL {
		require.NoError(t, db.Exec("CREATE DATABASE "+schemaName+" CHARACTER SET utf8mb4").Error)
		t.Cleanup(func() { assert.NoError(t, db.Exec("DROP DATABASE "+schemaName).Error) })
		// USE is not supported by MySQL's prepared-statement protocol. The
		// fixture owns one connection, so select its private database directly.
		_, err := sqlDB.Exec("USE " + schemaName)
		require.NoError(t, err)
	} else {
		require.NoError(t, db.Exec("CREATE SCHEMA "+schemaName).Error)
		t.Cleanup(func() { assert.NoError(t, db.Exec("DROP SCHEMA "+schemaName+" CASCADE").Error) })
		require.NoError(t, db.Exec("SET search_path TO "+schemaName).Error)
	}
	return db
}

func TestInitLogDBWithoutDedicatedDSNDisablesConversationCapture(t *testing.T) {
	previousLogDB := LOG_DB
	previousMainType, previousLogType := common.MainDatabaseType(), common.LogDatabaseType()
	previousStoreConfigured := common.ConversationLogStoreConfigured
	previousMaster := common.IsMasterNode
	t.Cleanup(func() {
		LOG_DB = previousLogDB
		common.SetDatabaseTypes(previousMainType, previousLogType)
		common.ConversationLogStoreConfigured = previousStoreConfigured
		common.IsMasterNode = previousMaster
		initCol()
	})
	t.Setenv("LOG_SQL_DSN", "")
	common.IsMasterNode = false
	common.ConversationLogStoreConfigured = true
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypePostgreSQL)

	require.NoError(t, InitLogDB())
	assert.Same(t, DB, LOG_DB)
	assert.Equal(t, common.DatabaseTypeSQLite, common.LogDatabaseType())
	assert.False(t, common.ConversationLogStoreConfigured)
}
