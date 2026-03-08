// Package healthcheck provides periodic health checking for engine instances.
package healthcheck

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/metrics"
	"go.zoe.im/lucario/pkg/registry"
)

// ConsumerState provides connection state for a consumer.
type ConsumerState interface {
	IsConnected() bool
}

// HealthChecker periodically checks the health of registered engines.
type HealthChecker struct {
	registry *registry.Registry
	metrics  *metrics.Metrics
	logger   *slog.Logger

	interval time.Duration
	timeout  time.Duration

	mu             sync.RWMutex
	consumers      map[string]ConsumerState
	disconnectedAt map[string]time.Time
}

// New creates a new HealthChecker.
func New(reg *registry.Registry, m *metrics.Metrics, logger *slog.Logger) *HealthChecker {
	return &HealthChecker{
		registry:       reg,
		metrics:        m,
		logger:         logger.With("component", "healthcheck"),
		interval:       15 * time.Second,
		timeout:        5 * time.Second,
		consumers:      make(map[string]ConsumerState),
		disconnectedAt: make(map[string]time.Time),
	}
}

// RegisterConsumer associates a consumer's connection state with an engine ID.
func (hc *HealthChecker) RegisterConsumer(instanceID string, c ConsumerState) {
	hc.mu.Lock()
	hc.consumers[instanceID] = c
	hc.mu.Unlock()
}

// UnregisterConsumer removes a consumer association.
func (hc *HealthChecker) UnregisterConsumer(instanceID string) {
	hc.mu.Lock()
	delete(hc.consumers, instanceID)
	delete(hc.disconnectedAt, instanceID)
	hc.mu.Unlock()
}

// Run starts the periodic health check loop. Blocks until ctx is cancelled.
func (hc *HealthChecker) Run(ctx context.Context) {
	ticker := time.NewTicker(hc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hc.checkAll(ctx)
		}
	}
}

func (hc *HealthChecker) checkAll(ctx context.Context) {
	engines := hc.registry.List()
	for _, e := range engines {
		if ctx.Err() != nil {
			return
		}
		status := hc.checkEngine(ctx, e)
		hc.updateStatus(e, status)
	}
}

func (hc *HealthChecker) checkEngine(ctx context.Context, e *engine.Engine) engine.EngineStatus {
	// Check ZMQ consumer connection state.
	hc.mu.RLock()
	cs, hasConsumer := hc.consumers[e.ID]
	hc.mu.RUnlock()

	if hasConsumer && !cs.IsConnected() {
		hc.mu.Lock()
		if _, ok := hc.disconnectedAt[e.ID]; !ok {
			hc.disconnectedAt[e.ID] = time.Now()
		}
		disconnectedFor := time.Since(hc.disconnectedAt[e.ID])
		hc.mu.Unlock()

		if disconnectedFor > 30*time.Second {
			return engine.EngineStatusDegraded
		}
	} else if hasConsumer {
		hc.mu.Lock()
		delete(hc.disconnectedAt, e.ID)
		hc.mu.Unlock()
	}

	// HTTP health check.
	if e.Address == "" {
		return engine.EngineStatusUnknown
	}

	url := fmt.Sprintf("http://%s/health", e.Address)
	reqCtx, cancel := context.WithTimeout(ctx, hc.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return engine.EngineStatusUnknown
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return engine.EngineStatusUnknown
	}
	resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		return engine.EngineStatusHealthy
	}
	return engine.EngineStatusDegraded
}

func (hc *HealthChecker) updateStatus(e *engine.Engine, newStatus engine.EngineStatus) {
	if e.Status != newStatus {
		hc.logger.Info("engine health status changed",
			"instance", e.ID,
			"from", e.Status,
			"to", newStatus,
		)
	}

	// Update health metric.
	var value float64
	switch newStatus {
	case engine.EngineStatusHealthy:
		value = 1
	case engine.EngineStatusDegraded:
		value = 0.5
	default:
		value = 0
	}
	hc.metrics.SetEngineHealth(e.ID, e.Model, value)
}
