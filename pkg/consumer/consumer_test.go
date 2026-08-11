package consumer

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
	"github.com/vmihailenco/msgpack/v5"
)

func mustEncodeKV(t *testing.T, msg events.KafkaKVEventMessage) []byte {
	t.Helper()
	return mustEncodeValue(t, map[string]any{"type": events.TypeKV, "event": msg})
}

func mustEncodeMetrics(t *testing.T, msg events.KafkaEngineMetricsEventMessage) []byte {
	t.Helper()
	return mustEncodeValue(t, map[string]any{"type": events.TypeEngineMetrics, "event": msg})
}

func mustEncodeValue(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := msgpack.Marshal(value)
	if err != nil {
		t.Fatalf("encode value: %v", err)
	}
	return encoded
}

func testConsumer(inner fwkafka.KsKafkaConsumer) *Consumer {
	return &Consumer{consumer: inner, started: make(chan struct{}), done: make(chan struct{})}
}

func TestConsumerParameterUsesAutomaticCommit(t *testing.T) {
	parameter := newConsumerParameter("topic", "group", "bizdef", &Consumer{})
	if parameter.ManualCommit || parameter.ManualMark {
		t.Fatalf("manual commit settings enabled: commit=%v mark=%v", parameter.ManualCommit, parameter.ManualMark)
	}
	if _, ok := parameter.Claim.(autoClaim); !ok || parameter.ManualClaim != nil {
		t.Fatalf("automatic claim not configured: Claim=%T ManualClaim=%T", parameter.Claim, parameter.ManualClaim)
	}
	if !parameter.AbandonPrefetchedMessagesOnSessionDone {
		t.Fatal("prefetched messages remain enabled after session shutdown")
	}
}

func TestAutoClaimDispatchesSynchronously(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	c := autoClaim{dispatch: func([]byte) (bool, error) {
		close(started)
		<-release
		return true, nil
	}}
	go func() {
		c.Consume(nil, fwkafka.MessageContext{})
		close(done)
	}()
	<-started
	select {
	case <-done:
		t.Fatal("Consume returned before dispatch completed")
	default:
	}
	close(release)
	<-done
}

func TestAutoClaimLeavesUncommittableEventUnmarked(t *testing.T) {
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Fatal("uncommittable callback returned normally")
		}
	}()
	autoClaim{dispatch: func([]byte) (bool, error) {
		return false, errors.New("retry aborted")
	}}.Consume(nil, fwkafka.MessageContext{})
}

func TestAutoClaimReturnsNormallyForCommittableEvent(t *testing.T) {
	autoClaim{dispatch: func([]byte) (bool, error) { return true, nil }}.
		Consume(nil, fwkafka.MessageContext{})
}

func TestPrepareDropsInvalidEvents(t *testing.T) {
	c := &Consumer{}
	for name, value := range map[string][]byte{
		"malformed msgpack": {0xc1},
		"flat kv message": mustEncodeValue(t, events.KafkaKVEventMessage{
			InstanceName: "engine-1", Payload: []byte("batch"),
		}),
		"typed kv missing instance_name": mustEncodeValue(t, map[string]any{
			"type": events.TypeKV, "event": events.KafkaKVEventMessage{Payload: []byte("batch")},
		}),
		"typed kv empty payload": mustEncodeValue(t, map[string]any{
			"type": events.TypeKV, "event": events.KafkaKVEventMessage{InstanceName: "engine-1"},
		}),
		"typed kv missing pod_uid": mustEncodeValue(t, map[string]any{
			"type": events.TypeKV, "event": map[string]any{"cluster_name": "cluster-a", "payload": []byte("batch")},
		}),
		"typed kv missing cluster_name": mustEncodeValue(t, map[string]any{
			"type": events.TypeKV, "event": map[string]any{"pod_uid": "uid-a", "payload": []byte("batch")},
		}),
		"malformed typed kv": mustEncodeValue(t, map[string]any{
			"type": events.TypeKV, "event": "not-an-object",
		}),
		"typed metrics missing identity": mustEncodeValue(t, map[string]any{
			"type": events.TypeEngineMetrics, "event": map[string]any{},
		}),
		"malformed typed metrics": mustEncodeValue(t, map[string]any{
			"type": events.TypeEngineMetrics, "event": "not-an-object",
		}),
	} {
		if err := c.prepare(value).dropErr; err == nil {
			t.Fatalf("prepare(%s) expected error", name)
		}
	}
}

func TestPreparedEventReadsLeaderWhenHandled(t *testing.T) {
	leader := false
	var got []bool
	c := &Consumer{
		isLeader: func() bool { return leader },
		handleKV: func(_ events.KafkaKVEventMessage, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
		handleMetrics: func(_ events.KafkaEngineMetricsEventMessage, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
	}
	kv := c.prepare(mustEncodeKV(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte(events.TypeKV), Payload: []byte("batch")}))
	metrics := c.prepare(mustEncodeMetrics(t, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: "2026-08-03T00:00:00Z",
	}))
	if kv.actorKey.eventType != events.TypeKV || metrics.actorKey.eventType != events.TypeEngineMetrics {
		t.Fatalf("routes = %q, %q", kv.actorKey.eventType, metrics.actorKey.eventType)
	}
	leader = true
	kv.handle()
	leader = false
	metrics.handle()
	if len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("handler leader states = %v", got)
	}
}

func TestPrepareRoutesEmptyTopicToKV(t *testing.T) {
	c := &Consumer{isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result { return events.Result{Disposition: events.Ack} }}
	p := c.prepare(mustEncodeKV(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")}))
	if p.dropErr != nil || p.actorKey.eventType != events.TypeKV {
		t.Fatalf("prepare = %q, %v", p.actorKey.eventType, p.dropErr)
	}
}

func TestPrepareRoutesCollectorTypedEnvelopes(t *testing.T) {
	var gotKV events.KafkaKVEventMessage
	var gotMetrics events.KafkaEngineMetricsEventMessage
	c := &Consumer{
		isLeader: func() bool { return true },
		handleKV: func(msg events.KafkaKVEventMessage, _ bool) events.Result {
			gotKV = msg
			return events.Result{Disposition: events.Ack}
		},
		handleMetrics: func(msg events.KafkaEngineMetricsEventMessage, _ bool) events.Result {
			gotMetrics = msg
			return events.Result{Disposition: events.Ack}
		},
	}
	kv := c.prepare(mustEncodeValue(t, map[string]any{
		"type": events.TypeKV,
		"event": events.KafkaKVEventMessage{
			ClusterName: "cluster-a",
			PodUID:      "uid-a",
			Topic:       []byte("kv-events"),
			Payload:     []byte("batch"),
		},
	}))
	metrics := c.prepare(mustEncodeValue(t, map[string]any{
		"type": events.TypeEngineMetrics,
		"event": map[string]any{
			"cluster_name": "cluster-a",
			"pod_uid":      "uid-a",
			"observed_at":  "2026-08-03T00:00:00Z",
			"metrics":      map[string]any{},
		},
	}))
	if kv.dropErr != nil || kv.actorKey.eventType != events.TypeKV {
		t.Fatalf("typed kv prepare = %q, %v", kv.actorKey.eventType, kv.dropErr)
	}
	if metrics.dropErr != nil || metrics.actorKey.eventType != events.TypeEngineMetrics {
		t.Fatalf("typed metrics prepare = %q, %v", metrics.actorKey.eventType, metrics.dropErr)
	}
	kv.handle()
	if gotKV.InstanceName != "v2.Y2x1c3Rlci1h.dWlkLWE" {
		t.Fatalf("normalized KV identity = %q", gotKV.InstanceName)
	}
	metrics.handle()
	if gotMetrics.ClusterName != "cluster-a" || gotMetrics.PodUID != "uid-a" || gotMetrics.Metrics == nil {
		t.Fatalf("decoded metrics = %+v", gotMetrics)
	}
}

type stoppedConsumer struct{}

func (stoppedConsumer) Start()                                             {}
func (stoppedConsumer) AddConsumeErrorHandler(fwkafka.ConsumeErrorHandler) {}
func (stoppedConsumer) Close() error                                       { return nil }

func TestConsumerReportsUnexpectedStop(t *testing.T) {
	c := testConsumer(stoppedConsumer{})
	if err := c.Start(); err == nil {
		t.Fatal("unexpected consumer stop was not reported")
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type blockingConsumer struct {
	started chan struct{}
	stop    chan struct{}
}

func (c *blockingConsumer) Start() {
	close(c.started)
	<-c.stop
}
func (*blockingConsumer) AddConsumeErrorHandler(fwkafka.ConsumeErrorHandler) {}
func (c *blockingConsumer) Close() error {
	close(c.stop)
	return nil
}

func TestConsumerAcceptsExpectedStop(t *testing.T) {
	inner := &blockingConsumer{started: make(chan struct{}), stop: make(chan struct{})}
	c := testConsumer(inner)
	result := make(chan error, 1)
	go func() { result <- c.Start() }()
	<-inner.started
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("expected stop returned error: %v", err)
	}
}

type blockingCloseConsumer struct {
	release chan struct{}
}

func (blockingCloseConsumer) Start()                                             {}
func (blockingCloseConsumer) AddConsumeErrorHandler(fwkafka.ConsumeErrorHandler) {}
func (c blockingCloseConsumer) Close() error {
	<-c.release
	return nil
}

func TestConsumerCloseHonorsContext(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	c := testConsumer(blockingCloseConsumer{release: release})
	_ = c.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v", err)
	}
}
