package events

import (
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func TestMessageValidate(t *testing.T) {
	if err := (KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")}).Validate(); err != nil {
		t.Fatalf("valid transport envelope rejected: %v", err)
	}
	if err := (KafkaKVEventMessage{Payload: []byte("batch")}).Validate(); err == nil {
		t.Fatal("transport envelope without instance_name accepted")
	}
	if err := (KafkaKVEventMessage{InstanceName: "engine-1"}).Validate(); err == nil {
		t.Fatal("transport envelope with empty payload accepted")
	}
}

func TestDecodeMessageRoundTrip(t *testing.T) {
	want := KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte("kv"), Sequence: 42, Payload: []byte("raw-batch")}
	encoded, err := msgpack.Marshal(want)
	if err != nil {
		t.Fatalf("encode transport envelope: %v", err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode transport envelope: %v", err)
	}
	if got.InstanceName != want.InstanceName || got.Sequence != want.Sequence ||
		string(got.Topic) != string(want.Topic) || string(got.Payload) != string(want.Payload) {
		t.Fatalf("round trip mismatch: got %+v want %+v", got, want)
	}
	if _, err := DecodeMessage([]byte("\xc1")); err == nil {
		t.Fatal("invalid msgpack accepted")
	}
}

func TestDecodeCollectorTypedKVEnvelope(t *testing.T) {
	want := KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte("kv-events"), Sequence: 42, Payload: []byte("raw-batch")}
	encoded, err := msgpack.Marshal(map[string]any{"type": TypeKV, "event": want})
	if err != nil {
		t.Fatalf("encode typed kv envelope: %v", err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode typed kv envelope: %v", err)
	}
	if got.InstanceName != want.InstanceName || got.Sequence != want.Sequence ||
		string(got.Topic) != string(want.Topic) || string(got.Payload) != string(want.Payload) {
		t.Fatalf("typed kv mismatch: got %+v want %+v", got, want)
	}
	if got := RouteOf(got); got != TypeKV {
		t.Fatalf("typed kv route = %q, want %q", got, TypeKV)
	}
}

func TestDecodeCollectorTypedEngineMetricsEnvelope(t *testing.T) {
	event := map[string]any{
		"cluster_name": "cluster-a",
		"pod_uid":      "uid-a",
		"observed_at":  "2026-08-03T00:00:00Z",
		"status":       "ok",
		"metrics":      map[string]any{},
	}
	encoded, err := msgpack.Marshal(map[string]any{"type": TypeEngineMetrics, "event": event})
	if err != nil {
		t.Fatalf("encode typed metrics envelope: %v", err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode typed metrics envelope: %v", err)
	}
	if got.ClusterName != "cluster-a" || got.PodUID != "uid-a" || len(got.Payload) == 0 {
		t.Fatalf("typed metrics message = %+v", got)
	}
	if got := RouteOf(got); got != TypeMetrics {
		t.Fatalf("typed metrics route = %q, want %q", got, TypeMetrics)
	}
}

func TestDecodeEngineMetricsOnlyReadsHeader(t *testing.T) {
	encoded, err := msgpack.Marshal(map[string]any{
		"type": TypeEngineMetrics,
		"event": map[string]any{
			"cluster_name": "cluster-a",
			"pod_uid":      "uid-a",
			"metrics":      "decoded by the metrics service",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	message, err := DecodeMessage(encoded)
	if err != nil || message.ClusterName != "cluster-a" || message.PodUID != "uid-a" {
		t.Fatalf("DecodeMessage() = %+v, %v", message, err)
	}
}

func TestDecodeTypedEnvelopeRejectsInvalidShape(t *testing.T) {
	for name, envelope := range map[string]any{
		"missing type":            map[string]any{"event": map[string]any{"instance_name": "engine-1"}},
		"missing event":           map[string]any{"type": TypeKV},
		"unknown type":            map[string]any{"type": "unknown", "event": map[string]any{}},
		"malformed kv event":      map[string]any{"type": TypeKV, "event": "not-an-object"},
		"malformed metrics event": map[string]any{"type": TypeEngineMetrics, "event": "not-an-object"},
	} {
		encoded, err := msgpack.Marshal(envelope)
		if err != nil {
			t.Fatalf("encode %s: %v", name, err)
		}
		if _, err := DecodeMessage(encoded); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestTypedEnvelopeTypeOverridesZMQTopic(t *testing.T) {
	encoded, err := msgpack.Marshal(map[string]any{
		"type": TypeKV,
		"event": KafkaKVEventMessage{
			InstanceName: "engine-1",
			Topic:        []byte(TypeMetrics),
			Payload:      []byte("batch"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got := RouteOf(msg); got != TypeKV {
		t.Fatalf("typed envelope route = %q, want %q", got, TypeKV)
	}
}

func TestRouteOf(t *testing.T) {
	for _, tc := range []struct {
		topic string
		want  string
	}{
		{topic: "", want: TypeKV},
		{topic: TypeKV, want: TypeKV},
		{topic: TypeMetrics, want: TypeMetrics},
		{topic: "unexpected", want: TypeKV},
	} {
		if got := RouteOf(KafkaKVEventMessage{Topic: []byte(tc.topic)}); got != tc.want {
			t.Fatalf("RouteOf(%q) = %q, want %q", tc.topic, got, tc.want)
		}
	}
}
