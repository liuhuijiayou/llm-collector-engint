package consumer

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

type fakeSession struct {
	ctx context.Context
}

func (s *fakeSession) Context() context.Context { return s.ctx }

func TestClaimDisposition(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	session := &fakeSession{ctx: ctx}
	c := &claim{}

	drop := preparedEvent{dropErr: errors.New("bad event")}
	if !c.process([]byte("bad"), fwkafka.MessageContext{Offset: 1}, session, drop) {
		t.Fatal("drop should return true")
	}

	cancel()
	retry := preparedEvent{handle: func() error { return errors.New("temporary") }}
	if c.process(nil, fwkafka.MessageContext{Offset: 2}, session, retry) {
		t.Fatal("retry with cancelled session should return false")
	}
}

func TestClaimRunsDifferentTypesConcurrently(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	kvStarted := make(chan struct{})
	releaseKV := make(chan struct{})
	metricsDone := make(chan struct{})
	c := &claim{
		partitionQueueCapacity: 10,
		prepare: func(value []byte) preparedEvent {
			switch string(value) {
			case events.TypeKV:
				return preparedEvent{typeName: events.TypeKV, handle: func() error {
					close(kvStarted)
					<-releaseKV
					return nil
				}}
			default:
				return preparedEvent{typeName: events.TypeMetrics, handle: func() error {
					close(metricsDone)
					return nil
				}}
			}
		},
	}

	c.enqueue([]byte(events.TypeKV), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-kvStarted
	c.enqueue([]byte(events.TypeMetrics), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
	select {
	case <-metricsDone:
	case <-time.After(time.Second):
		t.Fatal("metrics event did not run while KV event was blocked")
	}
	close(releaseKV)
	c.wait()
}

func TestClaimRunsSameTypeInPartitionOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	c := &claim{
		partitionQueueCapacity: 10,
		prepare: func(value []byte) preparedEvent {
			return preparedEvent{typeName: events.TypeKV, handle: func() error {
				if string(value) == "first" {
					close(firstStarted)
					<-releaseFirst
				} else {
					close(secondStarted)
				}
				return nil
			}}
		},
	}

	c.enqueue([]byte("first"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-firstStarted
	c.enqueue([]byte("second"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
	select {
	case <-secondStarted:
		t.Fatal("second event started before first completed")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second event did not start after first completed")
	}
	c.wait()
}

func TestClaimAppliesPartitionBackpressure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	c := &claim{
		partitionQueueCapacity: 1,
		prepare: func(value []byte) preparedEvent {
			return preparedEvent{typeName: events.TypeKV, handle: func() error {
				if string(value) == "first" {
					close(firstStarted)
					<-releaseFirst
				}
				return nil
			}}
		},
	}

	c.enqueue([]byte("first"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-firstStarted
	secondEnqueued := make(chan struct{})
	go func() {
		c.enqueue([]byte("second"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
		close(secondEnqueued)
	}()
	select {
	case <-secondEnqueued:
		t.Fatal("second event bypassed partition queue capacity")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-secondEnqueued:
	case <-time.After(time.Second):
		t.Fatal("second event remained blocked after capacity was released")
	}
	c.wait()
}

func TestClaimBackpressureStopsWithSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	session := &fakeSession{ctx: ctx}
	state := &partitionState{session: session, slots: make(chan struct{}, 1)}
	state.slots <- struct{}{}
	done := make(chan struct{})
	go func() {
		state.enqueue(&queuedEvent{})
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("session cancellation did not release backpressure")
	}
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
		handleKV: func(_ events.KVEvent, isLeader bool) error {
			got = append(got, isLeader)
			return nil
		},
		handleMetrics: func(_ events.MetricsEvent, isLeader bool) error {
			got = append(got, isLeader)
			return nil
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
	c := &Consumer{consumer: stoppedConsumer{}}
	if err := c.Start(); err == nil {
		t.Fatal("unexpected consumer stop was not reported")
	}
	if err := c.Close(); err != nil {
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
	c := &Consumer{consumer: inner}
	result := make(chan error, 1)
	go func() { result <- c.Start() }()
	<-inner.started
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("expected stop returned error: %v", err)
	}
}
