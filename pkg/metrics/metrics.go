// Package metrics provides Prometheus metrics for Lucario.
package metrics

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
)

// Metrics holds all Prometheus metrics for Lucario.
type Metrics struct {
	// Index metrics
	IndexBlocksTotal    *prometheus.GaugeVec
	IndexInstancesTotal prometheus.Gauge
	IndexEventsTotal    *prometheus.CounterVec

	// Consumer metrics
	ConsumerMessagesTotal   *prometheus.CounterVec
	ConsumerErrorsTotal     *prometheus.CounterVec
	ConsumerConnected       *prometheus.GaugeVec
	ConsumerReconnectsTotal *prometheus.CounterVec

	// API metrics
	APIRequestsTotal          *prometheus.CounterVec
	APIRequestDurationSeconds *prometheus.HistogramVec

	// Registry metrics
	RegistryEnginesTotal *prometheus.GaugeVec

	// Match metrics
	MatchPrefixRequestsTotal prometheus.Counter
	MatchPrefixHitRatio      prometheus.Histogram

	// Health check metrics
	EngineHealthStatus *prometheus.GaugeVec

	// Process metrics
	UptimeSeconds prometheus.Gauge
}

// New creates and registers all Prometheus metrics.
func New() *Metrics {
	m := &Metrics{
		IndexBlocksTotal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lucario_index_blocks_total",
			Help: "Total blocks per instance",
		}, []string{"instance_id"}),
		IndexInstancesTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lucario_index_instances_total",
			Help: "Total tracked instances",
		}),
		IndexEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lucario_index_events_total",
			Help: "Events processed",
		}, []string{"instance_id", "event_type"}),

		ConsumerMessagesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lucario_consumer_messages_total",
			Help: "ZMQ messages received",
		}, []string{"instance_id"}),
		ConsumerErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lucario_consumer_errors_total",
			Help: "Decode/processing errors",
		}, []string{"instance_id"}),
		ConsumerConnected: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lucario_consumer_connected",
			Help: "1 if connected, 0 if not",
		}, []string{"instance_id"}),
		ConsumerReconnectsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lucario_consumer_reconnects_total",
			Help: "Total reconnection attempts",
		}, []string{"instance_id"}),

		APIRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lucario_api_requests_total",
			Help: "API requests",
		}, []string{"method", "status"}),
		APIRequestDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "lucario_api_request_duration_seconds",
			Help: "Request latency",
		}, []string{"method"}),

		RegistryEnginesTotal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lucario_registry_engines_total",
			Help: "Engines by model and status",
		}, []string{"model", "status"}),

		MatchPrefixRequestsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lucario_match_prefix_requests_total",
			Help: "Total match queries",
		}),
		MatchPrefixHitRatio: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lucario_match_prefix_hit_ratio",
			Help:    "Distribution of best match ratios",
			Buckets: []float64{0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100},
		}),

		EngineHealthStatus: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lucario_engine_health_status",
			Help: "Engine health: 1=healthy, 0.5=degraded, 0=unknown",
		}, []string{"instance_id", "model"}),

		UptimeSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lucario_uptime_seconds",
			Help: "Process uptime in seconds",
		}),
	}

	prometheus.MustRegister(
		m.IndexBlocksTotal,
		m.IndexInstancesTotal,
		m.IndexEventsTotal,
		m.ConsumerMessagesTotal,
		m.ConsumerErrorsTotal,
		m.ConsumerConnected,
		m.ConsumerReconnectsTotal,
		m.APIRequestsTotal,
		m.APIRequestDurationSeconds,
		m.RegistryEnginesTotal,
		m.MatchPrefixRequestsTotal,
		m.MatchPrefixHitRatio,
		m.EngineHealthStatus,
		m.UptimeSeconds,
	)

	return m
}

// StartUptimeTracker starts a goroutine that updates the uptime gauge every 10s.
func (m *Metrics) StartUptimeTracker(ctx context.Context, startTime time.Time) {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			m.UptimeSeconds.Set(time.Since(startTime).Seconds())
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// --- Index observer implementation ---

// OnBlockStored updates index metrics after blocks are stored.
func (m *Metrics) OnBlockStored(instanceID string, instanceBlockCount int, totalInstances int) {
	m.IndexBlocksTotal.WithLabelValues(instanceID).Set(float64(instanceBlockCount))
	m.IndexInstancesTotal.Set(float64(totalInstances))
	m.IndexEventsTotal.WithLabelValues(instanceID, "block_stored").Inc()
}

// OnBlockRemoved updates index metrics after blocks are removed.
func (m *Metrics) OnBlockRemoved(instanceID string, instanceBlockCount int, totalInstances int) {
	m.IndexBlocksTotal.WithLabelValues(instanceID).Set(float64(instanceBlockCount))
	m.IndexInstancesTotal.Set(float64(totalInstances))
	m.IndexEventsTotal.WithLabelValues(instanceID, "block_removed").Inc()
}

// OnAllBlocksCleared updates index metrics after all blocks are cleared.
func (m *Metrics) OnAllBlocksCleared(instanceID string, totalInstances int) {
	m.IndexBlocksTotal.DeleteLabelValues(instanceID)
	m.IndexInstancesTotal.Set(float64(totalInstances))
	m.IndexEventsTotal.WithLabelValues(instanceID, "all_cleared").Inc()
}

// --- Consumer observer implementation ---

// OnMessageReceived increments the consumer message counter.
func (m *Metrics) OnMessageReceived(instanceID string) {
	m.ConsumerMessagesTotal.WithLabelValues(instanceID).Inc()
}

// OnError increments the consumer error counter.
func (m *Metrics) OnError(instanceID string) {
	m.ConsumerErrorsTotal.WithLabelValues(instanceID).Inc()
}

// OnConnected sets the consumer connected gauge to 1.
func (m *Metrics) OnConnected(instanceID string) {
	m.ConsumerConnected.WithLabelValues(instanceID).Set(1)
}

// OnDisconnected sets the consumer connected gauge to 0.
func (m *Metrics) OnDisconnected(instanceID string) {
	m.ConsumerConnected.WithLabelValues(instanceID).Set(0)
}

// OnReconnect increments the reconnection counter.
func (m *Metrics) OnReconnect(instanceID string) {
	m.ConsumerReconnectsTotal.WithLabelValues(instanceID).Inc()
}

// --- Registry metrics ---

// OnEngineAdd increments the registry engines gauge.
func (m *Metrics) OnEngineAdd(model, status string) {
	m.RegistryEnginesTotal.WithLabelValues(model, status).Inc()
}

// OnEngineRemove decrements the registry engines gauge.
func (m *Metrics) OnEngineRemove(model, status string) {
	m.RegistryEnginesTotal.WithLabelValues(model, status).Dec()
}

// --- Match metrics ---

// ObserveMatch records a match prefix query and its best ratio.
func (m *Metrics) ObserveMatch(bestRatio float64) {
	m.MatchPrefixRequestsTotal.Inc()
	m.MatchPrefixHitRatio.Observe(bestRatio)
}

// --- Health metrics ---

// SetEngineHealth updates the engine health status gauge.
func (m *Metrics) SetEngineHealth(instanceID, model string, value float64) {
	m.EngineHealthStatus.WithLabelValues(instanceID, model).Set(value)
}

// --- HTTP Middleware ---

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func routeLabel(r *http.Request) string {
	path := r.URL.Path
	switch {
	case path == "/v1/match_prefix":
		return "POST /v1/match_prefix"
	case path == "/v1/instances":
		return "GET /v1/instances"
	case strings.HasPrefix(path, "/v1/instances/"):
		return "GET /v1/instances/{id}"
	case strings.HasPrefix(path, "/v1/engines/model/"):
		return "GET /v1/engines/model/{model}"
	case path == "/v1/engines":
		return "GET /v1/engines"
	case strings.HasPrefix(path, "/v1/engines/"):
		return "GET /v1/engines/{id}"
	case path == "/healthz":
		return "GET /healthz"
	case path == "/metrics":
		return "GET /metrics"
	default:
		return r.Method + " other"
	}
}

// HTTPMiddleware wraps an HTTP handler with request counting and latency metrics.
func (m *Metrics) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rw, r)
		duration := time.Since(start).Seconds()

		method := routeLabel(r)
		status := http.StatusText(rw.statusCode)
		m.APIRequestsTotal.WithLabelValues(method, status).Inc()
		m.APIRequestDurationSeconds.WithLabelValues(method).Observe(duration)
	})
}

// --- gRPC Interceptor ---

// UnaryServerInterceptor returns a gRPC unary interceptor that records request metrics.
func (m *Metrics) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		duration := time.Since(start).Seconds()

		status := "OK"
		if err != nil {
			status = "ERROR"
		}

		m.APIRequestsTotal.WithLabelValues(info.FullMethod, status).Inc()
		m.APIRequestDurationSeconds.WithLabelValues(info.FullMethod).Observe(duration)

		return resp, err
	}
}
