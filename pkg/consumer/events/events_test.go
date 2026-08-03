package events

import (
	"strings"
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
	event := KafkaKVEventMessage{
		ClusterName: "cluster-a",
		PodUID:      "8db7d372-0c11-4f84-a744-cadcda35a4d0",
		Topic:       []byte("kv-events"),
		Sequence:    42,
		Payload:     []byte("raw-batch"),
	}
	encoded, err := msgpack.Marshal(map[string]any{"type": TypeKV, "event": event})
	if err != nil {
		t.Fatalf("encode typed kv envelope: %v", err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode typed kv envelope: %v", err)
	}
	wantInstanceName := "v2.Y2x1c3Rlci1h.OGRiN2QzNzItMGMxMS00Zjg0LWE3NDQtY2FkY2RhMzVhNGQw"
	if got.InstanceName != wantInstanceName || got.ClusterName != event.ClusterName || got.PodUID != event.PodUID ||
		got.Sequence != event.Sequence || string(got.Topic) != string(event.Topic) ||
		string(got.Payload) != string(event.Payload) {
		t.Fatalf("typed kv mismatch: got %+v", got)
	}
	if strings.Contains(got.InstanceName, "|") {
		t.Fatalf("normalized instance name contains kvsink separator: %q", got.InstanceName)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("normalized typed KV rejected by Layer A validation: %v", err)
	}
	if got := RouteOf(got); got != TypeKV {
		t.Fatalf("typed kv route = %q, want %q", got, TypeKV)
	}
}

func TestDecodeLegacyTypedKVEnvelopeKeepsInstanceName(t *testing.T) {
	event := KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte("kv-events"), Sequence: 42, Payload: []byte("raw-batch")}
	encoded, err := msgpack.Marshal(map[string]any{"type": TypeKV, "event": event})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got.InstanceName != event.InstanceName {
		t.Fatalf("legacy typed KV instance = %q, want %q", got.InstanceName, event.InstanceName)
	}
}

func TestDecodeTypedKVNewIdentityOverridesLegacyIdentity(t *testing.T) {
	event := KafkaKVEventMessage{
		InstanceName: "legacy-engine",
		ClusterName:  "cluster-a",
		PodUID:       "uid-a",
		Payload:      []byte("batch"),
	}
	encoded, err := msgpack.Marshal(map[string]any{"type": TypeKV, "event": event})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got.InstanceName != "v2.Y2x1c3Rlci1h.dWlkLWE" {
		t.Fatalf("normalized instance = %q", got.InstanceName)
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
		"kv missing pod_uid":      map[string]any{"type": TypeKV, "event": map[string]any{"cluster_name": "cluster-a"}},
		"kv missing cluster_name": map[string]any{"type": TypeKV, "event": map[string]any{"pod_uid": "uid-a"}},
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
