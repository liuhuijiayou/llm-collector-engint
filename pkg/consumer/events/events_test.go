package events

import "testing"

func TestEnvelopeValidate(t *testing.T) {
	if err := (Envelope{Type: TypeKV, KV: &KVEvent{Model: "model", InstanceID: "engine"}}).Validate(); err != nil {
		t.Fatalf("valid KV event rejected: %v", err)
	}
	if err := (Envelope{Type: TypeMetrics, Metrics: &MetricsEvent{InstanceID: "engine"}}).Validate(); err != nil {
		t.Fatalf("valid metrics event rejected: %v", err)
	}
	if err := (Envelope{Type: TypeKV}).Validate(); err == nil {
		t.Fatal("invalid KV event accepted")
	}
}
