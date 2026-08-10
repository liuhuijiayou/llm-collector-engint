// Package http provides the HTTP server framework.
package http

import (
	"io/fs"
	"log/slog"
	"math"
	stdhttp "net/http"
	"strconv"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/web"
	"github.com/gin-gonic/gin"
)

const historyTimeTolerance = 5 * time.Second

type Server struct {
	kvcache *kvcache.Service
	metrics *enginemetrics.Service
	ready   atomic.Bool
	active  atomic.Bool
}

func NewServer() *Server { return &Server{} }

func (s *Server) SetServices(kvcache *kvcache.Service, metrics *enginemetrics.Service) {
	s.kvcache = kvcache
	s.metrics = metrics
}

func (s *Server) SetActive(active bool) { s.active.Store(active) }
func (s *Server) SetReady(ready bool)   { s.ready.Store(ready) }

func (s *Server) Handler() stdhttp.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/healthz", s.healthz)
	router.Use(s.activeOnly())
	router.GET("/v1/models/:model/engine-metrics", s.engineMetricsHistory)
	if assets, err := fs.Sub(web.DistFiles, "dist"); err == nil {
		router.NoRoute(gin.WrapH(stdhttp.FileServer(stdhttp.FS(assets))))
	}
	return router
}

func (s *Server) engineMetricsHistory(c *gin.Context) {
	start := time.Now()
	httpStatus, model := "bad_request", ""
	defer perf.RecordCostUS(perf.MetricHTTPCostUS, start, func(panicked bool) []perf.Tag {
		if panicked {
			httpStatus = "internal_error"
		}
		return []perf.Tag{
			perf.Tag{Key: perf.TagEndpoint, Value: "GetEngineMetricsHistory"},
			perf.Tag{Key: perf.TagStatus, Value: httpStatus},
			perf.Tag{Key: perf.TagModel, Value: model},
		}
	})
	model = c.Param("model")
	fromMs, fromErr := strconv.ParseInt(c.Query("from_ms"), 10, 64)
	toMs, toErr := strconv.ParseInt(c.Query("to_ms"), 10, 64)
	if model == "" || fromErr != nil || toErr != nil || fromMs < 0 || fromMs >= toMs {
		c.JSON(stdhttp.StatusBadRequest, gin.H{"error": "model, from_ms, and to_ms are required; from_ms must be less than to_ms"})
		return
	}
	if toMs-fromMs > s.metrics.Retention().Milliseconds() {
		c.JSON(stdhttp.StatusBadRequest, gin.H{"error": "requested range exceeds engine metrics retention"})
		return
	}
	if !recentHistoryRange(fromMs, toMs, time.Now(), s.metrics.Retention()) {
		c.JSON(stdhttp.StatusBadRequest, gin.H{"error": "requested range is outside recent engine metrics retention"})
		return
	}
	limit := int64(1000)
	if raw := c.Query("limit"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed <= 0 || parsed > 5000 {
			c.JSON(stdhttp.StatusBadRequest, gin.H{"error": "limit must be between 1 and 5000"})
			return
		}
		limit = parsed
	}
	cursor := c.Query("cursor")
	if cursor != "" {
		cursorMs, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || cursorMs < fromMs || cursorMs >= toMs {
			c.JSON(stdhttp.StatusBadRequest, gin.H{"error": "invalid cursor"})
			return
		}
	}
	page, err := s.metrics.History(model, fromMs, toMs, limit, cursor)
	if err != nil {
		slog.Error("query engine metrics history", "model", model, "from_ms", fromMs, "to_ms", toMs, "limit", limit, "cursor", cursor, "error", err)
		httpStatus = "internal_error"
		c.JSON(stdhttp.StatusInternalServerError, gin.H{"error": "query engine metrics history"})
		return
	}
	httpStatus = "ok"
	c.JSON(stdhttp.StatusOK, jsonHistoryPage(page))
}

func recentHistoryRange(fromMs, toMs int64, now time.Time, retention time.Duration) bool {
	toleranceMs := historyTimeTolerance.Milliseconds()
	return fromMs >= now.Add(-retention).UnixMilli()-toleranceMs && toMs <= now.UnixMilli()+toleranceMs
}

type historyResponse struct {
	Model      string                    `json:"model"`
	FromMs     int64                     `json:"from_ms"`
	ToMs       int64                     `json:"to_ms"`
	Instances  []historyInstanceResponse `json:"instances"`
	NextCursor string                    `json:"next_cursor,omitempty"`
}

type historyInstanceResponse struct {
	Cluster      string                `json:"cluster"`
	PodUID       string                `json:"pod_uid"`
	Observations []observationResponse `json:"observations"`
}

type observationResponse struct {
	ObservedMs int64                           `json:"observed_ms"`
	Metrics    map[string]metricFamilyResponse `json:"metrics"`
}

type metricFamilyResponse struct {
	Type    string                 `json:"type"`
	Samples []metricSampleResponse `json:"samples"`
}

type metricSampleResponse struct {
	Value     *float64          `json:"value"`
	Labels    map[string]string `json:"labels"`
	Timestamp *int64            `json:"timestamp,omitempty"`
}

func jsonHistoryPage(page enginemetrics.HistoryPage) historyResponse {
	response := historyResponse{
		Model: page.Model, FromMs: page.FromMs, ToMs: page.ToMs, NextCursor: page.NextCursor,
		Instances: make([]historyInstanceResponse, 0, len(page.Instances)),
	}
	for _, instance := range page.Instances {
		converted := historyInstanceResponse{
			Cluster: instance.Cluster, PodUID: instance.PodUID,
			Observations: make([]observationResponse, 0, len(instance.Observations)),
		}
		for _, observation := range instance.Observations {
			converted.Observations = append(converted.Observations, observationResponse{
				ObservedMs: observation.ObservedMs,
				Metrics:    jsonMetricFamilies(observation.Metrics),
			})
		}
		response.Instances = append(response.Instances, converted)
	}
	return response
}

func jsonMetricFamilies(families map[string]events.MetricFamily) map[string]metricFamilyResponse {
	result := make(map[string]metricFamilyResponse, len(families))
	for name, family := range families {
		converted := metricFamilyResponse{Type: family.Type, Samples: make([]metricSampleResponse, 0, len(family.Samples))}
		for _, sample := range family.Samples {
			var value *float64
			if !math.IsNaN(sample.Value) && !math.IsInf(sample.Value, 0) {
				finite := sample.Value
				value = &finite
			}
			converted.Samples = append(converted.Samples, metricSampleResponse{
				Value: value, Labels: sample.Labels, Timestamp: sample.Timestamp,
			})
		}
		result[name] = converted
	}
	return result
}

func (s *Server) healthz(c *gin.Context) {
	if !s.ready.Load() {
		c.Status(stdhttp.StatusServiceUnavailable)
		return
	}
	c.String(stdhttp.StatusOK, "ok")
}

func (s *Server) activeOnly() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !s.active.Load() {
			c.JSON(stdhttp.StatusServiceUnavailable, gin.H{"error": "lucario is unavailable"})
			c.Abort()
			return
		}
		c.Next()
	}
}
