// Package engine defines the core Engine model representing an inference engine instance.
package engine

import "time"

// EngineStatus represents the health state of an engine.
type EngineStatus string

const (
	EngineStatusHealthy  EngineStatus = "healthy"
	EngineStatusDegraded EngineStatus = "degraded"
	EngineStatusUnknown  EngineStatus = "unknown"
)

// Engine represents an inference engine instance (a pod running SGLang/vLLM).
type Engine struct {
	ID      string            // unique identifier (e.g. pod name or addr)
	Address string            // network address (ip:port)
	Model   string            // model name being served
	Labels  map[string]string // arbitrary labels (from K8s, etc.)

	Status EngineStatus

	// Metadata from discovery
	PodName   string
	Namespace string
	DC        string // datacenter

	// ZMQ endpoint for KV events (derived from address or explicit)
	KVEventEndpoint string

	// Timestamps
	FirstSeen   time.Time
	LastUpdated time.Time
}
