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
	var decoded KafkaKVEventMessage
	if err := msgpack.Unmarshal(got.Event, &decoded); err != nil {
		t.Fatal(err)
	}
	if got.Type != TypeKV || decoded.InstanceName != want.InstanceName || decoded.Sequence != want.Sequence ||
		string(decoded.Topic) != string(want.Topic) || string(decoded.Payload) != string(want.Payload) {
		t.Fatalf("round trip mismatch: got %+v want %+v", decoded, want)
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
	var decoded KafkaKVEventMessage
	if err := msgpack.Unmarshal(got.Event, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := NormalizeTypedKVIdentity(&decoded); err != nil {
		t.Fatal(err)
	}
	wantInstanceName := "v2.Y2x1c3Rlci1h.OGRiN2QzNzItMGMxMS00Zjg0LWE3NDQtY2FkY2RhMzVhNGQw"
	if got.Type != TypeKV || decoded.InstanceName != wantInstanceName || decoded.ClusterName != event.ClusterName || decoded.PodUID != event.PodUID ||
		decoded.Sequence != event.Sequence || string(decoded.Topic) != string(event.Topic) ||
		string(decoded.Payload) != string(event.Payload) {
		t.Fatalf("typed kv mismatch: got %+v", decoded)
	}
	if strings.Contains(decoded.InstanceName, "|") {
		t.Fatalf("normalized instance name contains kvsink separator: %q", decoded.InstanceName)
	}
	if err := decoded.Validate(); err != nil {
		t.Fatalf("normalized typed KV rejected by Layer A validation: %v", err)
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
	var decoded KafkaKVEventMessage
	if err := msgpack.Unmarshal(got.Event, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := NormalizeTypedKVIdentity(&decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.InstanceName != event.InstanceName {
		t.Fatalf("legacy typed KV instance = %q, want %q", decoded.InstanceName, event.InstanceName)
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
	var decoded KafkaKVEventMessage
	if err := msgpack.Unmarshal(got.Event, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := NormalizeTypedKVIdentity(&decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.InstanceName != "v2.Y2x1c3Rlci1h.dWlkLWE" {
		t.Fatalf("normalized instance = %q", decoded.InstanceName)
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
	var decoded KafkaEngineMetricsEventMessage
	if err := msgpack.Unmarshal(got.Event, &decoded); err != nil {
		t.Fatal(err)
	}
	if got.Type != TypeEngineMetrics || decoded.ClusterName != "cluster-a" || decoded.PodUID != "uid-a" || decoded.Status != "ok" {
		t.Fatalf("typed metrics message = %+v", decoded)
	}
}

func TestDecodeTypedEnvelopeRejectsInvalidShape(t *testing.T) {
	for name, envelope := range map[string]any{
		"missing type":  map[string]any{"event": map[string]any{"instance_name": "engine-1"}},
		"missing event": map[string]any{"type": TypeKV},
		"unknown type":  map[string]any{"type": "unknown", "event": map[string]any{}},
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
			Topic:        []byte(TypeEngineMetrics),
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
	if msg.Type != TypeKV {
		t.Fatalf("typed envelope type = %q, want %q", msg.Type, TypeKV)
	}
}
