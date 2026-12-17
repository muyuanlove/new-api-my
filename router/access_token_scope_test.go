package router

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// accessTokenExemptRoutes are /api routes that never reach dashboard
// authentication, so a personal access token has no rule to satisfy there.
var accessTokenExemptRoutes = []string{
	// Anonymous pages and setup.
	"GET /api/setup",
	"POST /api/setup",
	"GET /api/status",
	"GET /api/uptime/status",
	"GET /api/notice",
	"GET /api/user-agreement",
	"GET /api/privacy-policy",
	"GET /api/about",
	"GET /api/home_page_content",
	"GET /api/ratio_config",
	"GET /api/user/groups",

	// Anonymous account entry points.
	"GET /api/verification",
	"GET /api/reset_password",
	"POST /api/user/reset",
	"POST /api/user/register",
	"GET /api/user/login/encryption-key",
	"POST /api/user/login",
	"POST /api/user/login/2fa",
	"POST /api/user/login/verify",
	"POST /api/user/login/passkey/begin",
	"POST /api/user/login/passkey/finish",
	"POST /api/user/passkey/login/begin",
	"POST /api/user/passkey/login/finish",
	"GET /api/oauth/wechat",
	"GET /api/oauth/telegram/login",
	"GET /api/oauth/telegram/bind/:flow_token",

	// Browser session cookie endpoints.
	"POST /api/user/auth/refresh",
	"POST /api/user/auth/logout",

	// Payment callbacks.
	"POST /api/stripe/webhook",
	"POST /api/creem/webhook",
	"POST /api/waffo/webhook",
	"POST /api/waffo-pancake/webhook/:env",
	"GET /api/user/epay/notify",
	"POST /api/user/epay/notify",
	"GET /api/subscription/epay/notify",
	"POST /api/subscription/epay/notify",
	"GET /api/subscription/epay/return",
	"POST /api/subscription/epay/return",

	// API key authentication (TokenAuthReadOnly).
	"GET /api/usage/token/",
	"GET /api/log/token",
}

// accessTokenHelperRoutes are declared through handlePermissionRoute outside
// channelPermissionRoutes.
var accessTokenHelperRoutes = map[string]authz.Permission{
	"GET /api/task_plugin_options": authz.TaskPluginBind,
	"GET /api/audit":               authz.AuditRead,
}

func newAccessTokenScopeTestEngine(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	// A permission route that is also in the static table panics here.
	require.NotPanics(t, func() {
		SetApiRouter(engine)
		SetDashboardRouter(engine)
		SetRelayRouter(engine)
		SetTaskPluginProtocolRouter(engine)
		SetVideoRouter(engine)
		SetTaskRouter(engine)
	})
	return engine
}

func TestConversationManagementOnlyAllowsDashboardSessions(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}))
	engine := gin.New()
	SetApiRouter(engine)

	// A root personal access token is still not an interactive root session.
	user := model.User{Username: "proxy-test", AffCode: "prxtst", Role: common.RoleRootUser, Group: "default", Status: common.UserStatusEnabled}
	require.NoError(t, model.DB.Create(&user).Error)
	suffix, err := common.GenerateRandomCharsKey(43)
	require.NoError(t, err)
	raw := model.AccessTokenPrefix + suffix
	token := model.UserAccessToken{Name: "s3-test", TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
	require.NoError(t, token.SetScopes([]string{"log:read"}))
	require.NoError(t, model.CreateUserAccessToken(user.Id, &token, service.AccessTokenMaxPerUser))
	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/api/conversation_logs/s3/speed_test"},
		{http.MethodGet, "/api/conversation_logs/daily_stats"},
		{http.MethodGet, "/api/conversation_logs/sftp"},
		{http.MethodPut, "/api/conversation_logs/sftp/connection"},
		{http.MethodPut, "/api/conversation_logs/sftp/enabled"},
	} {
		t.Run(route.path, func(t *testing.T) {
			rule, ok := middleware.AccessTokenRouteRule(route.method + " " + route.path)
			require.True(t, ok)
			assert.Equal(t, "session", rule.Kind())
			guest := httptest.NewRecorder()
			engine.ServeHTTP(guest, httptest.NewRequest(route.method, route.path, nil))
			require.Equal(t, http.StatusUnauthorized, guest.Code)
			req := httptest.NewRequest(route.method, route.path, nil)
			req.Header.Set("Authorization", "Bearer "+raw)
			denied := httptest.NewRecorder()
			engine.ServeHTTP(denied, req)
			assert.Equal(t, http.StatusForbidden, denied.Code)
			assert.Contains(t, denied.Body.String(), "AUTH_SESSION_REQUIRED")
		})
	}
}

func TestConversationDailyStatsDashboardAccess(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("CONVERSATION_SFTP_CONFIG", "")
	t.Setenv("TRUSTED_PROXIES", "none")
	t.Setenv("CRYPTO_SECRET", "")
	setupRelayRouterTestDB(t)
	common.IsMasterNode = true
	configured, secret := common.ConversationLogStoreConfigured, common.SessionSecret
	t.Cleanup(func() {
		common.ConversationLogStoreConfigured, common.SessionSecret = configured, secret
	})
	common.SessionSecret = "daily-stats-test-only"
	require.NoError(t, model.DB.AutoMigrate(&model.Channel{}, &model.UserSession{}, &model.AuditLog{}, &model.ConversationDailyVolume{}, &model.ConversationLog{}, &model.ConversationExportJob{}, &model.ConversationS3UploadLog{}, &model.ConversationSFTPItem{}, &model.ConversationSFTPBatch{}, &model.ConversationSFTPReject{}))
	now := common.GetTimestamp()
	require.NoError(t, model.DB.Create(&model.ConversationDailyVolume{CaptureSince: now - 60}).Error)
	require.NoError(t, model.CreateConversationLog(&model.ConversationLog{CreatedAt: now, StorageBytes: 123, RequestBody: "private-message"}))
	require.NoError(t, model.CreateConversationS3UploadLog(&model.ConversationS3UploadLog{
		JobId: "private-job", Bucket: "sample-bucket", Endpoint: "private-endpoint", ObjectKey: "private-path", FileSize: 64,
		FinishedAt: now, Status: model.ConversationS3UploadStatusSucceeded,
	}))
	engine := gin.New()
	SetApiRouter(engine)
	for _, tc := range []struct {
		name    string
		role    int
		enabled bool
		want    int
	}{
		{"admin", common.RoleAdminUser, true, http.StatusForbidden},
		{"nodb", common.RoleRootUser, false, http.StatusServiceUnavailable},
		{"root", common.RoleRootUser, true, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			common.ConversationLogStoreConfigured = tc.enabled
			user := model.User{Username: tc.name, AffCode: tc.name, Role: tc.role, Group: "default", Status: common.UserStatusEnabled}
			require.NoError(t, model.DB.Create(&user).Error)
			bundle, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "daily-stats-test")
			require.NoError(t, err)
			sftpReq := httptest.NewRequest(http.MethodGet, "/api/conversation_logs/sftp", nil)
			sftpReq.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
			sftpResp := httptest.NewRecorder()
			engine.ServeHTTP(sftpResp, sftpReq)
			require.Equal(t, tc.want, sftpResp.Code)
			const payload = `{"host":"files.example.org","port":22,"protocol":"SFTP","username":"demo","password":"unit-only-value","directory":"/upload","provider_code":"month","revision":"initial"}`
			update := func(url, origin, body, path string) *httptest.ResponseRecorder {
				r := httptest.NewRequest(http.MethodPut, url+"/api/conversation_logs/sftp/"+path, strings.NewReader(body))
				r.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
				r.Header.Set("Origin", origin)
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("X-SFTP-Action", "save")
				rec := httptest.NewRecorder()
				engine.ServeHTTP(rec, r)
				assert.NotContains(t, rec.Body.String(), "unit-only-value")
				assert.NotContains(t, rec.Body.String(), "sealed")
				return rec
			}
			put := func(url, origin, body string) *httptest.ResponseRecorder {
				return update(url, origin, body, "connection")
			}
			const endpoint = "https://console.example.org"
			toggle := func(body string) *httptest.ResponseRecorder { return update(endpoint, endpoint, body, "enabled") }
			if tc.want != http.StatusOK {
				require.Equal(t, tc.want, put(endpoint, endpoint, payload).Code)
				require.Equal(t, tc.want, toggle(`{"enabled":true,"revision":"initial"}`).Code)
			}
			if tc.want == http.StatusOK {
				common.IsMasterNode = false
				require.Equal(t, http.StatusForbidden, put(endpoint, endpoint, payload).Code)
				common.IsMasterNode = true
				require.Equal(t, http.StatusForbidden, put(endpoint, "https://other.example.org", payload).Code)
				const plain = "http://console.example.org:8080"
				require.Equal(t, http.StatusForbidden, put(plain, "http://console.example.org:8081", payload).Code)
				require.Equal(t, http.StatusForbidden, put(plain, "", payload).Code)
				require.Equal(t, http.StatusBadRequest, put("http://console.example.org", endpoint, strings.Replace(payload, "month", "other", 1)).Code)
				require.Equal(t, http.StatusBadRequest, put(endpoint, endpoint, strings.Replace(payload, "month", "other", 1)).Code)
				saved := put(plain, plain, payload)
				require.Equal(t, http.StatusOK, saved.Code, saved.Body.String())
				assert.Contains(t, saved.Body.String(), `"password_saved":true`)
				assert.Equal(t, "no-store", saved.Header().Get("Cache-Control"))
				require.Equal(t, http.StatusConflict, put(endpoint, endpoint, payload).Code)
				read := httptest.NewRecorder()
				engine.ServeHTTP(read, sftpReq.Clone(t.Context()))
				require.Equal(t, http.StatusOK, read.Code)
				assert.Contains(t, read.Body.String(), `"host":"files.example.org"`)
				assert.NotContains(t, read.Body.String(), "unit-only-value")
				assert.NotContains(t, read.Body.String(), "sealed")
				drain := make(chan struct{})
				done := service.StartConversationSFTP(t.Context(), drain)
				defer func() { close(drain); <-done }()
				var output struct {
					Data struct {
						Revision string `json:"revision"`
					} `json:"data"`
				}
				require.NoError(t, common.Unmarshal(saved.Body.Bytes(), &output))
				require.NotEmpty(t, output.Data.Revision)
				on := `{"enabled":true,"revision":"` + output.Data.Revision + `"}`
				require.Equal(t, http.StatusBadRequest, toggle(`{"enabled":true,"enabled":false,"revision":"a"}`).Code)
				require.Equal(t, http.StatusBadRequest, toggle(`{"enabled":true,"channels":[8],"revision":"a"}`).Code)
				require.Equal(t, http.StatusForbidden, update(endpoint, "https://other.example.org", on, "enabled").Code)
				require.Equal(t, http.StatusConflict, toggle(on).Code)
				require.NoError(t, model.DB.Create(&model.Channel{Id: 7, Status: common.ChannelStatusEnabled, OtherSettings: `{"conversation_log_enabled":true}`}).Error)
				enabled := toggle(on)
				require.Equal(t, http.StatusOK, enabled.Code, enabled.Body.String())
				assert.NotContains(t, enabled.Body.String(), "unit-only-value")
				require.NoError(t, common.Unmarshal(enabled.Body.Bytes(), &output))
				status, err := service.GetConversationSFTPStatus(t.Context())
				require.NoError(t, err)
				assert.True(t, status.CanSwitch)
				assert.Equal(t, "automatic", status.Mode)
				require.Equal(t, http.StatusConflict, toggle(on).Code)
				off := `{"enabled":false,"revision":"` + output.Data.Revision + `"}`
				require.Equal(t, http.StatusOK, toggle(off).Code)
				status, err = service.GetConversationSFTPStatus(t.Context())
				require.NoError(t, err)
				assert.Equal(t, "off", status.Mode)
				require.NoError(t, model.DB.Model(&model.UserSession{}).Where("user_id = ?", user.Id).Update("created_at", now-901).Error)
				expired := put(endpoint, endpoint, payload)
				require.Equal(t, http.StatusForbidden, expired.Code)
				assert.Contains(t, expired.Body.String(), "SFTP_LOGIN")
				assert.Equal(t, http.StatusForbidden, toggle(on).Code)
				assert.Equal(t, "no-store", sftpResp.Header().Get("Cache-Control"))
				assert.Contains(t, sftpResp.Body.String(), `"mode":"off"`)
				assert.NotContains(t, sftpResp.Body.String(), "private-")
			}
			req := httptest.NewRequest(http.MethodGet, "/api/conversation_logs/daily_stats?days=2", nil)
			req.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
			resp := httptest.NewRecorder()
			engine.ServeHTTP(resp, req)
			require.Equal(t, tc.want, resp.Code)
			assert.NotContains(t, resp.Body.String(), "private-")
			if tc.want == http.StatusOK {
				assert.Equal(t, "no-store", resp.Header().Get("Cache-Control"))
				var result struct {
					Success bool                         `json:"success"`
					Data    model.ConversationDailyStats `json:"data"`
				}
				require.NoError(t, common.Unmarshal(resp.Body.Bytes(), &result))
				require.True(t, result.Success)
				require.Len(t, result.Data.Days, 2)
				assert.EqualValues(t, 123, result.Data.Days[0].CapturedBytes+result.Data.Days[1].CapturedBytes)
				assert.EqualValues(t, 64, result.Data.Days[0].BucketBytes+result.Data.Days[1].BucketBytes)
				assert.Contains(t, resp.Body.String(), "sample-bucket")
			}
		})
	}
}

func TestAccessTokenRouteRulesCoverEveryDashboardRoute(t *testing.T) {
	engine := newAccessTokenScopeTestEngine(t)
	exempt := map[string]bool{}
	for _, key := range accessTokenExemptRoutes {
		exempt[key] = true
	}
	registered := map[string]bool{}
	panel := map[string]bool{}
	for _, route := range engine.Routes() {
		if !strings.HasPrefix(route.Path, "/api/") && !strings.HasPrefix(route.Path, "/pg/") {
			continue
		}
		key := route.Method + " " + route.Path
		registered[key] = true
		if !exempt[key] {
			panel[key] = true
		}
	}
	for _, key := range accessTokenExemptRoutes {
		assert.True(t, registered[key], "exempt route %s is no longer registered", key)
	}

	declared := map[string]int{}
	for _, key := range middleware.AccessTokenRouteRuleKeys() {
		declared[key]++
	}
	for key := range panel {
		assert.Equal(t, 1, declared[key], "panel route %s must be declared exactly once", key)
	}
	for key := range declared {
		assert.True(t, panel[key], "declared route %s is not a registered panel route", key)
	}

	permissionRoutes := map[string]authz.Permission{}
	for _, route := range channelPermissionRoutes {
		permissionRoutes[route.method+" "+joinPaths("/api/channel", route.path)] = route.permission
	}
	for key, permission := range accessTokenHelperRoutes {
		permissionRoutes[key] = permission
	}
	for key, permission := range permissionRoutes {
		rule, ok := middleware.AccessTokenRouteRule(key)
		require.True(t, ok, key)
		assert.Equal(t, "scope", rule.Kind(), key)
		assert.Equal(t, service.AccessTokenScopeOf(permission), rule.Scope(), key)
	}
}

func TestDashboardPerfMetricsRequiresAdminReadAccess(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}, &model.PerfMetric{}))
	engine := gin.New()
	SetApiRouter(engine)
	for _, tc := range []struct {
		name, scope string
		role, want  int
	}{
		{"guest", "", 0, http.StatusUnauthorized},
		{"member", "log:read", common.RoleCommonUser, http.StatusForbidden},
		{"admin-profile", "profile:read", common.RoleAdminUser, http.StatusForbidden},
		{"admin-log", "log:read", common.RoleAdminUser, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/data/perf-metrics/summary", nil)
			if tc.role != 0 {
				user := model.User{Username: tc.name, AffCode: tc.name, Role: tc.role, Group: "default", Status: common.UserStatusEnabled}
				require.NoError(t, model.DB.Create(&user).Error)
				suffix, err := common.GenerateRandomCharsKey(43)
				require.NoError(t, err)
				raw := model.AccessTokenPrefix + suffix
				token := model.UserAccessToken{Name: tc.name, TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
				require.NoError(t, token.SetScopes([]string{tc.scope}))
				require.NoError(t, model.CreateUserAccessToken(user.Id, &token, service.AccessTokenMaxPerUser))
				req.Header.Set("Authorization", "Bearer "+raw)
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, req)
			assert.Equal(t, tc.want, recorder.Code)
			assert.Contains(t, recorder.Header().Get("Cache-Control"), "no-store")
		})
	}
}

func TestAccessTokenCatalogCoversEveryPermission(t *testing.T) {
	catalog := service.AccessTokenCatalog(1, common.RoleRootUser)
	scopes := map[string]bool{}
	resources := map[string]int{}
	for _, group := range catalog {
		for _, resource := range group.Resources {
			resources[resource.Resource]++
			for _, action := range resource.Actions {
				scopes[resource.Resource+":"+action.Action] = true
			}
		}
	}
	for _, permission := range authz.AllPermissions() {
		assert.True(t, scopes[service.AccessTokenScopeOf(permission)], "root catalog lacks %s", service.AccessTokenScopeOf(permission))
	}
	for resource, count := range resources {
		assert.Equal(t, 1, count, "resource %s appears in more than one catalog entry", resource)
	}
}

func TestAccessTokenVerificationScopesAreAllListed(t *testing.T) {
	files, err := filepath.Glob("../service/*.go")
	require.NoError(t, err)
	fileSet := token.NewFileSet()
	var scopes []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fileSet, file, nil, 0)
		require.NoError(t, err)
		for _, declaration := range parsed.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.CONST {
				continue
			}
			for _, spec := range general.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if !strings.HasPrefix(name.Name, "VerificationScope") || i >= len(value.Values) {
						continue
					}
					literal, ok := value.Values[i].(*ast.BasicLit)
					require.True(t, ok, name.Name)
					scope, err := strconv.Unquote(literal.Value)
					require.NoError(t, err)
					scopes = append(scopes, scope)
				}
			}
		}
	}
	require.NotEmpty(t, scopes)
	for _, scope := range scopes {
		_, listed := service.AccessTokenVerificationScope(scope)
		assert.True(t, listed, "verification scope %s has no access token rule", scope)
	}
}
