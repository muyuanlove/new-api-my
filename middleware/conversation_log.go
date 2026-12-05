package middleware

import (
	"net/http"

	"github.com/QuantumNous/new-api/common"

	"github.com/gin-gonic/gin"
)

// RequireConversationLogStore guards conversation-log endpoints: when no
// supported relational conversation-log database is configured, the
// feature is unavailable and all its APIs return 503 so callers (and the UI)
// can detect it. This mirrors the capture-side gate in service.recordConversationLog.
func RequireConversationLogStore() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !common.ConversationLogStoreConfigured {
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"success": false,
				"message": "Conversation log feature is disabled: configure LOG_SQL_DSN with a dedicated SQLite, MySQL, or PostgreSQL database (ClickHouse supports usage logs only).",
			})
			c.Abort()
			return
		}
		c.Next()
	}
}
