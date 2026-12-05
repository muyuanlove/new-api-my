package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConversationLogPartitioningActiveRequiresPostgresDedicatedStoreAndFlag(t *testing.T) {
	previousMainType := common.MainDatabaseType()
	previousLogType := common.LogDatabaseType()
	previousStoreConfigured := common.ConversationLogStoreConfigured
	previousPartitioningEnabled := common.ConversationLogPartitioningEnabled
	t.Cleanup(func() {
		common.SetDatabaseTypes(previousMainType, previousLogType)
		common.ConversationLogStoreConfigured = previousStoreConfigured
		common.ConversationLogPartitioningEnabled = previousPartitioningEnabled
	})

	cases := []struct {
		name       string
		mainType   common.DatabaseType
		logType    common.DatabaseType
		dedicated  bool
		enabled    bool
		wantActive bool
	}{
		{"postgres_log_sqlite_main", common.DatabaseTypeSQLite, common.DatabaseTypePostgreSQL, true, true, true},
		{"postgres_log_mysql_main", common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL, true, true, true},
		{"no_dedicated_store", common.DatabaseTypePostgreSQL, common.DatabaseTypePostgreSQL, false, true, false},
		{"flag_disabled", common.DatabaseTypeSQLite, common.DatabaseTypePostgreSQL, true, false, false},
		{"sqlite_log_postgres_main", common.DatabaseTypePostgreSQL, common.DatabaseTypeSQLite, true, true, false},
		{"mysql_log_postgres_main", common.DatabaseTypePostgreSQL, common.DatabaseTypeMySQL, true, true, false},
		{"clickhouse_log_postgres_main", common.DatabaseTypePostgreSQL, common.DatabaseTypeClickHouse, false, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			common.SetDatabaseTypes(tc.mainType, tc.logType)
			common.ConversationLogStoreConfigured = tc.dedicated
			common.ConversationLogPartitioningEnabled = tc.enabled
			assert.Equal(t, tc.wantActive, ConversationLogPartitioningActive())
		})
	}
}

func TestConversationLogPostgresMaintenanceIgnoresPrimaryDatabaseType(t *testing.T) {
	previousMainType := common.MainDatabaseType()
	previousLogType := common.LogDatabaseType()
	previousLogDB := LOG_DB
	t.Cleanup(func() {
		common.SetDatabaseTypes(previousMainType, previousLogType)
		LOG_DB = previousLogDB
	})

	// PostgreSQL in the primary store must never route PG-specific maintenance
	// queries to a separately configured SQLite/MySQL/ClickHouse log store.
	LOG_DB = nil
	for _, logType := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypeClickHouse} {
		t.Run(string(logType), func(t *testing.T) {
			common.SetDatabaseTypes(common.DatabaseTypePostgreSQL, logType)
			ratio, ok := conversationLogTableBloatRatio()
			assert.Zero(t, ratio)
			assert.False(t, ok)
			ran, err := VacuumFullConversationLogsIfBloated(2, 1<<30)
			require.NoError(t, err)
			assert.False(t, ran)
		})
	}
}

func TestPartitionHourStart(t *testing.T) {
	cases := []struct {
		ts   int64
		want int64
	}{
		{0, 0},
		{3599, 0},
		{3600, 3600},
		{3601, 3600},
		{1780668536, 1780668000}, // floors to the hour boundary
	}
	for _, c := range cases {
		if got := partitionHourStart(c.ts); got != c.want {
			t.Fatalf("partitionHourStart(%d) = %d, want %d", c.ts, got, c.want)
		}
	}
}

func TestPartitionNameRoundTrip(t *testing.T) {
	for _, hourStart := range []int64{0, 3600, 1780668000} {
		name := partitionNameForStart(hourStart)
		got, ok := partitionStartFromName(name)
		if !ok {
			t.Fatalf("partitionStartFromName(%q) failed to parse", name)
		}
		if got != hourStart {
			t.Fatalf("round trip for %d: name=%q parsed=%d", hourStart, name, got)
		}
	}
}

func TestPartitionStartFromNameRejectsForeign(t *testing.T) {
	for _, name := range []string{"conversation_logs", "other_p_123", "conversation_logs_p_abc", ""} {
		if _, ok := partitionStartFromName(name); ok {
			t.Fatalf("partitionStartFromName(%q) should not parse", name)
		}
	}
}
