// Package events defines the Kafka envelope shared by Lucario consumers.
package events

import "fmt"

const (
	TypeKV      = "kv"
	TypeMetrics = "metrics"
)

type Disposition uint8

const (
	Ack Disposition = iota
	Retry
	Drop
)

type Result struct {
	Disposition Disposition
	Err         error
}

type Envelope struct {
	Type    string        `json:"type"`
	KV      *KVEvent      `json:"kv,omitempty"`
	Metrics *MetricsEvent `json:"metrics,omitempty"`
}

type KVEvent struct {
	Model       string  `json:"model"`
	InstanceID  string  `json:"instance_id"`
	Kind        string  `json:"kind"`
	BlockHashes []int64 `json:"block_hashes"`
}

type MetricsEvent struct {
	InstanceID  string             `json:"instance_id"`
	TimestampMs int64              `json:"timestamp_ms,omitempty"`
	Values      map[string]float64 `json:"values"`
}

func (e Envelope) Validate() error {
	switch e.Type {
	case TypeKV:
		if e.KV == nil || e.KV.Model == "" || e.KV.InstanceID == "" {
			return fmt.Errorf("invalid kv event")
		}
	case TypeMetrics:
		if e.Metrics == nil || e.Metrics.InstanceID == "" {
			return fmt.Errorf("invalid metrics event")
		}
	default:
		return fmt.Errorf("unknown event type %q", e.Type)
	}
	return nil
}
