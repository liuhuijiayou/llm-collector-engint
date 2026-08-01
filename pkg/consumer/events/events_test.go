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
