// Package http provides the HTTP server framework.
package http

import (
	"io/fs"
	stdhttp "net/http"
	"sync/atomic"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/metrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/web"
	"github.com/gin-gonic/gin"
)

type Server struct {
	redis   *redis.Client
	kvcache *kvcache.Service
	metrics *metrics.Service
	ready   atomic.Bool
	active  atomic.Bool
}

func NewServer(redis *redis.Client) *Server { return &Server{redis: redis} }

func (s *Server) SetServices(kvcache *kvcache.Service, metrics *metrics.Service) {
	s.kvcache = kvcache
	s.metrics = metrics
}

func (s *Server) SetActive(active bool) { s.active.Store(active) }
func (s *Server) SetReady(ready bool)   { s.ready.Store(ready) }

func (s *Server) Handler() stdhttp.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/healthz", s.healthz)
	router.Use(s.leaderOnly())
	if assets, err := fs.Sub(web.DistFiles, "dist"); err == nil {
		router.NoRoute(gin.WrapH(stdhttp.FileServer(stdhttp.FS(assets))))
	}
	return router
}

func (s *Server) healthz(c *gin.Context) {
	if !s.ready.Load() || s.redis.Commands().Ping().Err() != nil {
		c.Status(stdhttp.StatusServiceUnavailable)
		return
	}
	c.String(stdhttp.StatusOK, "ok")
}

func (s *Server) leaderOnly() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !s.active.Load() {
			c.JSON(stdhttp.StatusServiceUnavailable, gin.H{"error": "lucario is not leader"})
			c.Abort()
			return
		}
		c.Next()
	}
}
