package router

import (
	"embed"
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/controller"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/gin-contrib/gzip"
	"github.com/gin-contrib/static"
	"github.com/gin-gonic/gin"
)

// WebAssets holds the embedded dashboard frontend assets.
type WebAssets struct {
	BuildFS          embed.FS
	IndexPage        []byte
	ClassicBuildFS   embed.FS
	ClassicIndexPage []byte
}

func SetWebRouter(router *gin.Engine, assets WebAssets, pluginDispatcher gin.HandlerFunc) {
	frontendFS := companionFileSystem{
		primary:   common.EmbedFolder(assets.BuildFS, "web/dist"),
		companion: common.EmbedFolder(assets.ClassicBuildFS, "web/classic/dist"),
	}
	setFrontendRouter(router, frontendFS, assets.IndexPage, assets.ClassicIndexPage, pluginDispatcher)
}

// Companion assets have their own namespace so both bundles can coexist.
type companionFileSystem struct {
	primary   static.ServeFileSystem
	companion static.ServeFileSystem
}

func (f companionFileSystem) Exists(prefix, path string) bool {
	if strings.HasPrefix(path, "/classic-assets/") {
		return f.companion.Exists(prefix, path)
	}
	return f.primary.Exists(prefix, path)
}

func (f companionFileSystem) Open(name string) (http.File, error) {
	if strings.HasPrefix(name, "/classic-assets/") {
		return f.companion.Open(name)
	}
	return f.primary.Open(name)
}

func setFrontendRouter(router *gin.Engine, frontendFS static.ServeFileSystem, indexPage, classicIndexPage []byte, pluginDispatcher gin.HandlerFunc) {
	compress := gzip.Gzip(gzip.DefaultCompression)

	router.NoRoute(
		pluginDispatcher,
		middleware.RouteTag("web"),
		func(c *gin.Context) {
			// ServeFrontendFiles sends build files already compressed.
			if !frontendFS.Exists("/", c.Request.URL.Path) {
				compress(c)
			}
		},
		middleware.AccessTokenAudit(),
		middleware.GlobalWebRateLimit(frontendFS),
		middleware.Cache(),
		middleware.ServeFrontendFiles(frontendFS),
		func(c *gin.Context) {
			if strings.HasPrefix(c.Request.RequestURI, "/v1") || strings.HasPrefix(c.Request.RequestURI, "/api") || strings.HasPrefix(c.Request.RequestURI, "/assets") || strings.HasPrefix(c.Request.RequestURI, "/classic-assets/") {
				controller.RelayNotFound(c)
				return
			}
			c.Header("Cache-Control", "no-cache")
			switch strings.TrimSuffix(c.Request.URL.Path, "/") {
			case "/console/conversation-logs/content", "/model-status":
				c.Data(http.StatusOK, "text/html; charset=utf-8", classicIndexPage)
			default:
				c.Data(http.StatusOK, "text/html; charset=utf-8", indexPage)
			}
		},
	)
}
