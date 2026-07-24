package consumer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

type fakeSession struct {
	ctx     context.Context
	mu      sync.Mutex
	marks   []int64
	commits int
}

func (s *fakeSession) Context() context.Context { return s.ctx }

func (s *fakeSession) MarkOffsetByContext(ctx fwkafka.MessageContext) {
	s.mu.Lock()
	s.marks = append(s.marks, ctx.Offset)
	s.mu.Unlock()
}

func (s *fakeSession) Commit() {
	s.mu.Lock()
	s.commits++
	s.mu.Unlock()
}

func (s *fakeSession) counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.marks), s.commits
}

func TestCommitterBatchAndInterval(t *testing.T) {
	session := &fakeSession{ctx: context.Background()}
	batch := newCommitter(2, time.Hour)
	batch.start()
	batch.mark(session, fwkafka.MessageContext{Offset: 1})
	if marks, commits := session.counts(); marks != 1 || commits != 0 {
		t.Fatalf("after first mark: marks=%d commits=%d", marks, commits)
	}
	batch.mark(session, fwkafka.MessageContext{Offset: 2})
	if marks, commits := session.counts(); marks != 2 || commits != 1 {
		t.Fatalf("after batch: marks=%d commits=%d", marks, commits)
	}
	batch.stop()

	session = &fakeSession{ctx: context.Background()}
	interval := newCommitter(100, 10*time.Millisecond)
	interval.start()
	interval.mark(session, fwkafka.MessageContext{Offset: 1})
	deadline := time.After(time.Second)
	for {
		if _, commits := session.counts(); commits == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("interval did not commit")
		case <-time.After(time.Millisecond):
		}
	}
	interval.stop()
}

func TestCommitterConcurrentMarks(t *testing.T) {
	session := &fakeSession{ctx: context.Background()}
	committer := newCommitter(10, time.Hour)
	committer.start()
	defer committer.stop()
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			committer.mark(session, fwkafka.MessageContext{Offset: int64(i)})
		}()
	}
	wg.Wait()
	if marks, commits := session.counts(); marks != 100 || commits != 10 {
		t.Fatalf("marks=%d commits=%d", marks, commits)
	}
}

func TestCommitterCommitsEverySessionAndFlushesOnStop(t *testing.T) {
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()
	first := &fakeSession{ctx: firstCtx}
	second := &fakeSession{ctx: secondCtx}
	committer := newCommitter(2, time.Hour)
	committer.start()
	committer.mark(first, fwkafka.MessageContext{Offset: 1})
	committer.mark(second, fwkafka.MessageContext{Offset: 2})
	if _, commits := first.counts(); commits != 1 {
		t.Fatalf("first session commits=%d", commits)
	}
	if _, commits := second.counts(); commits != 1 {
		t.Fatalf("second session commits=%d", commits)
	}
	committer.mark(first, fwkafka.MessageContext{Offset: 3})
	committer.commitSession(first)
	if _, commits := first.counts(); commits != 2 {
		t.Fatalf("first session commits after session flush=%d", commits)
	}
	committer.mark(second, fwkafka.MessageContext{Offset: 3})
	cancelSecond()
	committer.mark(second, fwkafka.MessageContext{Offset: 4})
	committer.stop()
	if marks, commits := second.counts(); marks != 2 || commits != 2 {
		t.Fatalf("second session after cancellation: marks=%d commits=%d", marks, commits)
	}
}

func TestClaimDisposition(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	session := &fakeSession{ctx: ctx}
	committer := newCommitter(2, time.Hour)
	committer.start()
	defer committer.stop()

	drop := &claim{dispatch: func([]byte) events.Result {
		return events.Result{Disposition: events.Drop, Err: errors.New("bad event")}
	}, committer: committer}
	drop.consume([]byte("bad"), fwkafka.MessageContext{Offset: 1}, session)

	retry := &claim{dispatch: func([]byte) events.Result {
		return events.Result{Disposition: events.Retry, Err: errors.New("temporary")}
	}, committer: committer}
	cancel()
	retry.consume(nil, fwkafka.MessageContext{Offset: 2}, session)

	if marks, commits := session.counts(); marks != 1 || commits != 0 {
		t.Fatalf("marks=%d commits=%d", marks, commits)
	}
}

func TestClaimRunsDifferentTypesConcurrentlyAndMarksInOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	committer := newCommitter(100, time.Hour)
	kvStarted := make(chan struct{})
	releaseKV := make(chan struct{})
	metricsDone := make(chan struct{})
	claim := &claim{
		partitionQueueCapacity: 10,
		prepare: func(value []byte) preparedEvent {
			switch string(value) {
			case events.TypeKV:
				return preparedEvent{typeName: events.TypeKV, handle: func() events.Result {
					close(kvStarted)
					<-releaseKV
					return events.Result{Disposition: events.Ack}
				}}
			default:
				return preparedEvent{typeName: events.TypeMetrics, handle: func() events.Result {
					close(metricsDone)
					return events.Result{Disposition: events.Ack}
				}}
			}
		},
		committer: committer,
	}

	claim.enqueue([]byte(events.TypeKV), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-kvStarted
	claim.enqueue([]byte(events.TypeMetrics), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
	select {
	case <-metricsDone:
	case <-time.After(time.Second):
		t.Fatal("metrics event did not run while KV event was blocked")
	}
	if marks, _ := session.counts(); marks != 0 {
		t.Fatalf("marked past unfinished offset: marks=%d", marks)
	}

	close(releaseKV)
	deadline := time.After(time.Second)
	for {
		if marks, _ := session.counts(); marks == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("completed offsets were not marked")
		case <-time.After(time.Millisecond):
		}
	}
	claim.wait()
}

func TestClaimRunsSameTypeInPartitionOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	committer := newCommitter(100, time.Hour)
	defer committer.stop()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	claim := &claim{
		partitionQueueCapacity: 10,
		prepare: func(value []byte) preparedEvent {
			return preparedEvent{typeName: events.TypeKV, handle: func() events.Result {
				if string(value) == "first" {
					close(firstStarted)
					<-releaseFirst
				} else {
					close(secondStarted)
				}
				return events.Result{Disposition: events.Ack}
			}}
		},
		committer: committer,
	}

	claim.enqueue([]byte("first"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-firstStarted
	claim.enqueue([]byte("second"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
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
	claim.wait()
}

func TestClaimAppliesPartitionBackpressure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	session := &fakeSession{ctx: ctx}
	committer := newCommitter(100, time.Hour)
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	claim := &claim{
		partitionQueueCapacity: 1,
		committer:              committer,
		prepare: func(value []byte) preparedEvent {
			return preparedEvent{typeName: events.TypeKV, handle: func() events.Result {
				if string(value) == "first" {
					close(firstStarted)
					<-releaseFirst
				}
				return events.Result{Disposition: events.Ack}
			}}
		},
	}

	claim.enqueue([]byte("first"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 1}, session)
	<-firstStarted
	secondEnqueued := make(chan struct{})
	go func() {
		claim.enqueue([]byte("second"), fwkafka.MessageContext{Topic: "events", Partition: 1, Offset: 2}, session)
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
	claim.wait()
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
	consumer := &Consumer{}
	for _, value := range [][]byte{
		[]byte("{"),
		[]byte(`{"type":"unknown"}`),
	} {
		if result := consumer.Dispatch(value); result.Disposition != events.Drop || result.Err == nil {
			t.Fatalf("Dispatch(%q) = %+v", value, result)
		}
	}
}

func TestPreparedEventReadsLeaderWhenHandled(t *testing.T) {
	leader := false
	var got []bool
	consumer := &Consumer{
		isLeader: func() bool { return leader },
		handleKV: func(_ events.KVEvent, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
		handleMetrics: func(_ events.MetricsEvent, isLeader bool) events.Result {
			got = append(got, isLeader)
			return events.Result{Disposition: events.Ack}
		},
	}
	kv := consumer.prepare([]byte(`{"type":"kv","kv":{"model":"model","instance_id":"engine"}}`))
	metrics := consumer.prepare([]byte(`{"type":"metrics","metrics":{"instance_id":"engine"}}`))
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
	c := &Consumer{consumer: stoppedConsumer{}, committer: newCommitter(1, time.Second)}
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
	c := &Consumer{consumer: inner, committer: newCommitter(1, time.Second)}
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
