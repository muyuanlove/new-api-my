package model

import (
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateOptionValueRejectsInvalidMaxTokenAutoGroups(t *testing.T) {
	for _, value := range []string{"", "0", "-1", "1.5", "invalid"} {
		t.Run(value, func(t *testing.T) {
			assert.Error(t, validateOptionValue("MaxTokenAutoGroups", value))
		})
	}
	require.NoError(t, validateOptionValue("MaxTokenAutoGroups", "999999"))
}

func TestValidateOptionValueRejectsSystemTaskRetentionBelowOneDay(t *testing.T) {
	for _, value := range []string{"", "0", "-1", "1.5", "invalid"} {
		t.Run(value, func(t *testing.T) {
			assert.Error(t, validateOptionValue("system_task_setting.retention_days", value))
		})
	}
	require.NoError(t, validateOptionValue("system_task_setting.retention_days", "1"))
	require.NoError(t, validateOptionValue("system_task_setting.retention_days", "30"))
}

func TestConversationS3OptionValidationBeforeSave(t *testing.T) {
	const key = "conversation_log_setting.s3"
	const companionKey = "conversation-s3-option-test"
	baseline := conversation_log_setting.S3Setting{
		Enabled: true, Endpoint: "https://storage.example.invalid", Region: "test-region",
		Bucket: "primary", AccessKey: "test-only-access", SecretKey: "test-only-secret",
		UploadConcurrency: 4, RotationMaxObjects: 200,
	}
	baselineJSON, err := common.Marshal(baseline)
	require.NoError(t, err)
	target := conversation_log_setting.S3TargetSetting{
		Enabled: true, Endpoint: baseline.Endpoint, Region: baseline.Region,
		Bucket: "secondary", AccessKey: baseline.AccessKey, SecretKey: baseline.SecretKey,
	}
	multi := baseline
	multi.AdditionalTargets = []conversation_log_setting.S3TargetSetting{target}
	multiJSON, err := common.Marshal(multi)
	require.NoError(t, err)
	t.Setenv("CRYPTO_SECRET", "temporary-options-test-fixture")
	proxied := baseline
	proxied.AdditionalTargets = []conversation_log_setting.S3TargetSetting{target}
	proxied.AdditionalTargets[0].Proxy = conversation_log_setting.S3ProxySetting{URL: "socks5://proxy.invalid:1080", Username: "test", Password: "temporary-options-credential"}
	plaintext, err := common.Marshal(proxied)
	require.NoError(t, err)
	require.NoError(t, proxied.ResolveProxyPasswords(conversation_log_setting.S3Setting{}, true))
	sealed, err := common.Marshal(proxied)
	require.NoError(t, err)
	require.NotContains(t, string(sealed), "temporary-options-credential")
	duplicate := target
	duplicate.Bucket = baseline.Bucket
	duplicateJSON, err := common.Marshal([]conversation_log_setting.S3TargetSetting{duplicate})
	require.NoError(t, err)

	for _, dialect := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(dialect), func(t *testing.T) {
			previousDB := DB
			previousMainType, previousLogType := common.MainDatabaseType(), common.LogDatabaseType()
			common.OptionMapRWMutex.Lock()
			previousOptions := common.OptionMap
			common.OptionMap = make(map[string]string)
			common.OptionMapRWMutex.Unlock()
			cfg, ok := config.GlobalConfig.Get("conversation_log_setting").(*conversation_log_setting.ConversationLogSetting)
			require.True(t, ok)
			previousS3 := cfg.S3
			t.Cleanup(func() {
				DB = previousDB
				common.SetDatabaseTypes(previousMainType, previousLogType)
				initCol()
				cfg.S3 = previousS3
				common.OptionMapRWMutex.Lock()
				common.OptionMap = previousOptions
				common.OptionMapRWMutex.Unlock()
			})
			db := conversationMigrationTestDB(t, dialect)
			DB = db
			common.SetMainDatabaseType(dialect)
			initCol()
			require.NoError(t, db.AutoMigrate(&Option{}, &SystemTask{}))
			var version string
			versionQuery := "SELECT version()"
			if dialect == common.DatabaseTypeSQLite {
				versionQuery = "SELECT sqlite_version()"
			}
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("database version: %s", version)

			for _, bulk := range []bool{false, true} {
				name := "single"
				if bulk {
					name = "bulk"
				}
				t.Run(name, func(t *testing.T) {
					for _, tc := range []struct {
						name    string
						value   string
						invalid bool
						want    conversation_log_setting.S3Setting
					}{
						{name: "malformed JSON", value: `{"enabled":`, invalid: true},
						{name: "too many targets", value: `{"additional_targets":[` + strings.Repeat(`{},`, conversation_log_setting.MaxAdditionalS3Targets) + `{}]}`, invalid: true},
						{name: "duplicate enabled destination", value: `{"additional_targets":` + string(duplicateJSON) + `}`, invalid: true},
						// Legacy partial updates must inherit the existing primary fields.
						{name: "legacy", value: `{"enabled":true}`, want: baseline},
						{name: "multi", value: string(multiJSON), want: multi},
						{name: "protected proxy", value: string(sealed), want: proxied},
						{name: "plaintext proxy rejected", value: string(plaintext), invalid: true},
					} {
						t.Run(tc.name, func(t *testing.T) {
							cfg.S3 = baseline
							common.OptionMapRWMutex.Lock()
							common.OptionMap[key] = string(baselineJSON)
							common.OptionMap[companionKey] = "before"
							common.OptionMapRWMutex.Unlock()
							require.NoError(t, db.Save(&Option{Key: key, Value: string(baselineJSON)}).Error)
							require.NoError(t, db.Save(&Option{Key: companionKey, Value: "before"}).Error)
							var beforeTasks int64
							require.NoError(t, db.Model(&SystemTask{}).Count(&beforeTasks).Error)

							var err error
							if bulk {
								err = UpdateOptionsBulk(map[string]string{key: tc.value, companionKey: "after"})
							} else {
								err = UpdateOption(key, tc.value)
							}
							wantValue, wantCompanion, wantTasks := tc.value, "before", beforeTasks+1
							wantS3 := tc.want
							if tc.invalid {
								require.Error(t, err)
								wantValue, wantTasks, wantS3 = string(baselineJSON), beforeTasks, baseline
							} else {
								require.NoError(t, err)
								if bulk {
									wantCompanion = "after"
								}
							}
							assert.Equal(t, wantValue, requireOptionValue(t, db, key))
							assert.Equal(t, wantCompanion, requireOptionValue(t, db, companionKey))
							common.OptionMapRWMutex.RLock()
							storedValue, storedCompanion := common.OptionMap[key], common.OptionMap[companionKey]
							common.OptionMapRWMutex.RUnlock()
							assert.Equal(t, wantValue, storedValue)
							assert.Equal(t, wantCompanion, storedCompanion)
							assert.Equal(t, wantS3, cfg.S3)
							var afterTasks int64
							require.NoError(t, db.Model(&SystemTask{}).Count(&afterTasks).Error)
							assert.Equal(t, wantTasks, afterTasks)
						})
					}
				})
			}
		})
	}
}
