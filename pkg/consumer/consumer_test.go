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

func mustEncode(t *testing.T, msg events.KafkaKVEventMessage) []byte {
	t.Helper()
	value, err := msgpack.Marshal(msg)
	if err != nil {
		t.Fatalf("encode transport envelope: %v", err)
	}
	return value
}

func testConsumer(inner fwkafka.KsKafkaConsumer) *Consumer {
	return &Consumer{consumer: inner, started: make(chan struct{}), done: make(chan struct{}), stop: make(chan struct{})}
}

func TestClaimDispatchesSynchronously(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	c := claim{dispatch: func([]byte) error {
		close(started)
		<-release
		return nil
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

func TestClaimDropsHandlerPanic(t *testing.T) {
	claim{dispatch: func([]byte) error { panic("failed") }}.Consume(nil, fwkafka.MessageContext{})
}

func TestDispatchDropsInvalidEvents(t *testing.T) {
	c := &Consumer{stop: make(chan struct{})}
	for name, value := range map[string][]byte{
		"malformed msgpack":     {0xc1},
		"missing instance_name": mustEncode(t, events.KafkaKVEventMessage{Payload: []byte("batch")}),
		"empty payload":         mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1"}),
	} {
		if err := c.Dispatch(value); err == nil {
			t.Fatalf("Dispatch(%s) expected error", name)
		}
	}
}

func TestPreparedEventReadsLeaderWhenHandled(t *testing.T) {
	leader := false
	var got []bool
	c := &Consumer{
		stop:     make(chan struct{}),
		isLeader: func() bool { return leader },
		handleKV: func(_ events.KafkaKVEventMessage, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
		handleMetrics: func(_ events.KafkaKVEventMessage, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
	}
	kv := c.prepare(mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte(events.TypeKV), Payload: []byte("batch")}))
	metrics := c.prepare(mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Topic: []byte(events.TypeMetrics), Payload: []byte("batch")}))
	if kv.typeName != events.TypeKV || metrics.typeName != events.TypeMetrics {
		t.Fatalf("routes = %q, %q", kv.typeName, metrics.typeName)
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
	c := &Consumer{stop: make(chan struct{}), isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result { return events.Result{Disposition: events.Ack} }}
	p := c.prepare(mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")}))
	if p.dropErr != nil || p.typeName != events.TypeKV {
		t.Fatalf("prepare = %q, %v", p.typeName, p.dropErr)
	}
}

func TestDispatchRetriesThenAcks(t *testing.T) {
	attempts := 0
	c := &Consumer{stop: make(chan struct{}), isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result {
			attempts++
			if attempts < 3 {
				return events.Result{Disposition: events.Retry, Err: errors.New("transient")}
			}
			return events.Result{Disposition: events.Ack}
		}}
	value := mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")})
	if err := c.Dispatch(value); err != nil {
		t.Fatalf("Dispatch after retries = %v", err)
	}
	if attempts != 3 {
		t.Fatalf("handler attempts = %d, want 3", attempts)
	}
}

func TestDispatchGivesUpAfterMaxAttempts(t *testing.T) {
	attempts := 0
	c := &Consumer{stop: make(chan struct{}), isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result {
			attempts++
			return events.Result{Disposition: events.Retry, Err: errors.New("permanent")}
		}}
	value := mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")})
	if err := c.Dispatch(value); err == nil {
		t.Fatal("Dispatch did not report exhausted retries")
	}
	if attempts != retryMaxAttempts {
		t.Fatalf("handler attempts = %d, want %d", attempts, retryMaxAttempts)
	}
}

func TestDispatchAbortsRetryOnShutdown(t *testing.T) {
	stop := make(chan struct{})
	c := &Consumer{stop: stop, isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result {
			return events.Result{Disposition: events.Retry, Err: errors.New("transient")}
		}}
	value := mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")})
	result := make(chan error, 1)
	go func() { result <- c.Dispatch(value) }()
	close(stop)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("Dispatch did not report aborted retry")
		}
	case <-time.After(time.Second):
		t.Fatal("Dispatch did not abort on shutdown")
	}
}

func TestDispatchRejectsInvalidDisposition(t *testing.T) {
	c := &Consumer{stop: make(chan struct{}), isLeader: func() bool { return false },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result {
			return events.Result{Disposition: events.Disposition(99)}
		}}
	value := mustEncode(t, events.KafkaKVEventMessage{InstanceName: "engine-1", Payload: []byte("batch")})
	if err := c.Dispatch(value); err == nil {
		t.Fatal("Dispatch accepted invalid disposition")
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
