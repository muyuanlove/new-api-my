package controller

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func updateChannelConversationLogTestSettings(t *testing.T, values map[string]string) {
	t.Helper()
	cfg := config.GlobalConfig.Get("conversation_log_setting")
	require.NotNil(t, cfg)
	require.NoError(t, config.UpdateConfigFromMap(cfg, values))
}

func restoreChannelConversationLogTestSettings(t *testing.T) {
	t.Helper()
	previous := conversation_log_setting.GetSetting()
	t.Cleanup(func() {
		if previous.CaptureEnabled {
			updateChannelConversationLogTestSettings(t, map[string]string{"capture_enabled": "true"})
		} else {
			updateChannelConversationLogTestSettings(t, map[string]string{"capture_enabled": "false"})
		}
	})
}

func newChannelConversationLogTestContext(role int) *gin.Context {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/channel", nil)
	ctx.Set("role", role)
	return ctx
}

func TestNormalizeChannelConversationLogSettingDisablesWhenGlobalCaptureOff(t *testing.T) {
	restoreChannelConversationLogTestSettings(t)
	updateChannelConversationLogTestSettings(t, map[string]string{"capture_enabled": "false"})

	channel := &model.Channel{}
	channel.SetOtherSettings(dto.ChannelOtherSettings{
		ConversationLogEnabled: true,
	})

	normalizeChannelConversationLogSetting(newChannelConversationLogTestContext(common.RoleRootUser), channel, nil)

	require.False(t, channel.GetOtherSettings().ConversationLogEnabled)
}

func TestNormalizeChannelConversationLogSettingPreservesNonRootOriginWhenGlobalCaptureOn(t *testing.T) {
	restoreChannelConversationLogTestSettings(t)
	updateChannelConversationLogTestSettings(t, map[string]string{"capture_enabled": "true"})

	origin := &model.Channel{}
	origin.SetOtherSettings(dto.ChannelOtherSettings{
		ConversationLogEnabled: true,
	})
	channel := &model.Channel{}
	channel.SetOtherSettings(dto.ChannelOtherSettings{
		ConversationLogEnabled: false,
	})

	normalizeChannelConversationLogSetting(newChannelConversationLogTestContext(common.RoleAdminUser), channel, origin)

	require.True(t, channel.GetOtherSettings().ConversationLogEnabled)
}

func TestUpdateChannelOmittedSettingsPreservesConversationAndClientConfig(t *testing.T) {
	setupTaskPluginBindChannelTest(t)
	previousMemory := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = false
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemory })
	settings := `{"conversation_log_enabled":true,"client_restriction_enabled":true,"client_restriction_clients":["codex"],"plugin_config":{"region":"eu"}}`
	channel := &model.Channel{Type: 1, Name: "original", Key: "test-key", Models: "gpt-test", Group: "default", Status: common.ChannelStatusEnabled, OtherSettings: settings}
	require.NoError(t, model.DB.Create(channel).Error)
	for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
		t.Run(fmt.Sprint(role), func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Set("id", 1)
			ctx.Set("role", role)
			ctx.Request = httptest.NewRequest(http.MethodPut, "/api/channel/", strings.NewReader(fmt.Sprintf(`{"id":%d,"name":"renamed"}`, channel.Id)))
			ctx.Request.Header.Set("Content-Type", "application/json")
			UpdateChannel(ctx)
			var response struct {
				Success bool `json:"success"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			require.True(t, response.Success, recorder.Body.String())
			stored, err := model.GetChannelById(channel.Id, true)
			require.NoError(t, err)
			require.Equal(t, "renamed", stored.Name)
			require.JSONEq(t, settings, stored.OtherSettings)
		})
	}
}

func TestNormalizeChannelConversationLogSettingPreservesUnchangedJSON(t *testing.T) {
	restoreChannelConversationLogTestSettings(t)
	updateChannelConversationLogTestSettings(t, map[string]string{"capture_enabled": "true"})
	// Sensitive-field authorization compares stored settings with the submitted
	// string. A no-op normalization must not reorder keys or drop extension data.
	settings := `{ "plugin_config": {"region":"eu"}, "conversation_log_enabled": true, "future_extension": 7 }`
	origin := &model.Channel{OtherSettings: settings}
	for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
		channel := &model.Channel{OtherSettings: settings}
		normalizeChannelConversationLogSetting(newChannelConversationLogTestContext(role), channel, origin)
		require.Equal(t, settings, channel.OtherSettings)
	}
}
