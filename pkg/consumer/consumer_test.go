package consumer

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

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
	c := &Consumer{}
	for _, value := range [][]byte{
		[]byte("{"),
		[]byte(`{"type":"unknown"}`),
	} {
		if err := c.Dispatch(value); err == nil {
			t.Fatalf("Dispatch(%q) expected error", value)
		}
	}
}

func TestPreparedEventReadsLeaderWhenHandled(t *testing.T) {
	leader := false
	var got []bool
	c := &Consumer{
		isLeader: func() bool { return leader },
		handleKV: func(_ events.KVEvent, isLeader bool) {
			got = append(got, isLeader)
		},
		handleMetrics: func(_ events.MetricsEvent, isLeader bool) {
			got = append(got, isLeader)
		},
	}
	kv := c.prepare([]byte(`{"type":"kv","kv":{"model":"model","instance_id":"engine"}}`))
	metrics := c.prepare([]byte(`{"type":"metrics","metrics":{"instance_id":"engine"}}`))
	leader = true
	kv.handle()
	leader = false
	metrics.handle()
	if len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("handler leader states = %v", got)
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

func testConsumer(inner fwkafka.KsKafkaConsumer) *Consumer {
	return &Consumer{consumer: inner, started: make(chan struct{}), done: make(chan struct{})}
}
