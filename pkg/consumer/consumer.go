// Package consumer consumes and dispatches Lucario Kafka events.
package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/metrics"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

type Consumer struct {
	consumer      fwkafka.KsKafkaConsumer
	handleKV      func(events.KVEvent, bool) events.Result
	handleMetrics func(events.MetricsEvent, bool) events.Result
	isLeader      func() bool
	claim         *claim
	committer     *committer
	closing       atomic.Bool
}

func New(topic, group, bizdef string, commitBatchSize int, commitInterval time.Duration, partitionQueueCapacity int, isLeader func() bool, kv *kvcache.Service, metrics *metrics.Service) (*Consumer, error) {
	if commitBatchSize <= 0 || commitInterval <= 0 || partitionQueueCapacity <= 0 {
		return nil, fmt.Errorf("kafka commit batch size, interval, and partition queue capacity must be positive")
	}
	if isLeader == nil {
		return nil, fmt.Errorf("isLeader is required")
	}
	c := &Consumer{handleKV: kv.Handle, handleMetrics: metrics.Handle, isLeader: isLeader, committer: newCommitter(commitBatchSize, commitInterval)}
	c.claim = &claim{prepare: c.prepare, committer: c.committer, partitionQueueCapacity: partitionQueueCapacity}
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(fwkafka.ConsumerParameter{
		BizDif: bizdef, Name: "lucario", Topic: topic, GroupID: group,
		ManualClaim: c.claim, ManualCommit: true, ManualMark: true,
	})
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return c, nil
}

func (c *Consumer) Start() error {
	c.committer.start()
	c.consumer.Start()
	if c.closing.Load() {
		return nil
	}
	return fmt.Errorf("kafka consumer stopped unexpectedly")
}

func (c *Consumer) Close() error {
	c.closing.Store(true)
	err := c.consumer.Close()
	if c.claim != nil {
		c.claim.wait()
	}
	c.committer.stop()
	return err
}

func (c *Consumer) Dispatch(value []byte) events.Result {
	return c.prepare(value).handle()
}

type preparedEvent struct {
	typeName string
	handle   func() events.Result
}

func (c *Consumer) prepare(value []byte) preparedEvent {
	var event events.Envelope
	if err := json.Unmarshal(value, &event); err != nil {
		return preparedEvent{handle: func() events.Result { return events.Result{Disposition: events.Drop, Err: err} }}
	}
	if err := event.Validate(); err != nil {
		return preparedEvent{handle: func() events.Result { return events.Result{Disposition: events.Drop, Err: err} }}
	}
	switch event.Type {
	case events.TypeKV:
		return preparedEvent{typeName: event.Type, handle: func() events.Result { return c.handleKV(*event.KV, c.isLeader()) }}
	case events.TypeMetrics:
		return preparedEvent{typeName: event.Type, handle: func() events.Result { return c.handleMetrics(*event.Metrics, c.isLeader()) }}
	default:
		return preparedEvent{handle: func() events.Result {
			return events.Result{Disposition: events.Drop, Err: fmt.Errorf("unknown event type %q", event.Type)}
		}}
	}
}

type claim struct {
	dispatch               func([]byte) events.Result
	prepare                func([]byte) preparedEvent
	committer              *committer
	partitionQueueCapacity int
	mu                     sync.Mutex
	states                 map[partitionKey]*partitionState
	wg                     sync.WaitGroup
}

func (c *claim) Consume(value []byte, ctx fwkafka.MessageContext, session fwkafka.KSConsumerSession) {
	c.enqueue(value, ctx, session)
}

func (c *claim) enqueue(value []byte, ctx fwkafka.MessageContext, session kafkaSession) {
	prepared := c.prepare(value)
	c.state(ctx, session).enqueue(&queuedEvent{value: value, ctx: ctx, preparedEvent: prepared})
}

func (c *claim) consume(value []byte, ctx fwkafka.MessageContext, session kafkaSession) {
	if c.process(value, ctx, session, func() events.Result { return c.dispatch(value) }) {
		c.committer.mark(session, ctx)
	}
}

func (c *claim) process(value []byte, ctx fwkafka.MessageContext, session kafkaSession, handle func() events.Result) bool {
	delay := 100 * time.Millisecond
	attempt := 0
	for {
		result := handle()
		switch result.Disposition {
		case events.Ack:
			return true
		case events.Drop:
			slog.Error("drop Kafka event", "error", result.Err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
			return true
		case events.Retry:
			attempt++
			slog.Error("retry Kafka event", "error", result.Err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "attempt", attempt, "retry_after", delay)
		default:
			result.Err = fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
			attempt++
			slog.Error("retry Kafka event", "error", result.Err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "attempt", attempt, "retry_after", delay)
		}
		if !wait(session.Context(), delay) {
			return false
		}
		delay = min(delay*2, 5*time.Second)
	}
}

type partitionKey struct {
	topic     string
	partition int32
	ctx       context.Context
}

type partitionState struct {
	claim   *claim
	session kafkaSession
	key     partitionKey
	mu      sync.Mutex
	slots   chan struct{}
	queues  map[string][]*queuedEvent
	running map[string]bool
	pending []*queuedEvent
}

type queuedEvent struct {
	preparedEvent
	value []byte
	ctx   fwkafka.MessageContext
	done  bool
}

func (c *claim) state(ctx fwkafka.MessageContext, session kafkaSession) *partitionState {
	key := partitionKey{topic: ctx.Topic, partition: ctx.Partition, ctx: session.Context()}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.states == nil {
		c.states = make(map[partitionKey]*partitionState)
	}
	if state := c.states[key]; state != nil {
		return state
	}
	state := &partitionState{claim: c, session: session, key: key, slots: make(chan struct{}, c.partitionQueueCapacity), queues: make(map[string][]*queuedEvent), running: make(map[string]bool)}
	c.states[key] = state
	go func() {
		<-key.ctx.Done()
		c.committer.commitSession(session)
		c.mu.Lock()
		delete(c.states, key)
		c.mu.Unlock()
	}()
	return state
}

func (s *partitionState) enqueue(event *queuedEvent) {
	select {
	case s.slots <- struct{}{}:
	case <-s.session.Context().Done():
		return
	}
	s.mu.Lock()
	s.pending = append(s.pending, event)
	s.queues[event.typeName] = append(s.queues[event.typeName], event)
	if !s.running[event.typeName] {
		s.running[event.typeName] = true
		s.claim.wg.Add(1)
		go s.run(event.typeName)
	}
	s.mu.Unlock()
}

func (s *partitionState) run(typeName string) {
	defer s.claim.wg.Done()
	for {
		s.mu.Lock()
		queue := s.queues[typeName]
		if len(queue) == 0 || s.session.Context().Err() != nil {
			delete(s.queues, typeName)
			delete(s.running, typeName)
			s.mu.Unlock()
			return
		}
		event := queue[0]
		s.queues[typeName] = queue[1:]
		s.mu.Unlock()

		if !s.claim.process(event.value, event.ctx, s.session, event.handle) {
			return
		}
		s.complete(event)
	}
}

func (s *partitionState) complete(event *queuedEvent) {
	s.mu.Lock()
	event.done = true
	var completed []*queuedEvent
	for len(s.pending) > 0 && s.pending[0].done {
		completed = append(completed, s.pending[0])
		s.pending = s.pending[1:]
	}
	s.mu.Unlock()
	for _, event := range completed {
		s.claim.committer.mark(s.session, event.ctx)
	}
	for range completed {
		<-s.slots
	}
}

func (c *claim) wait() {
	c.wg.Wait()
}

type kafkaSession interface {
	Context() context.Context
	MarkOffsetByContext(fwkafka.MessageContext)
	Commit()
}

type committer struct {
	mu        sync.Mutex
	sessions  map[context.Context]*sessionMarks
	dirty     int
	batch     int
	interval  time.Duration
	stopCh    chan struct{}
	done      chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once
}

type sessionMarks struct {
	session kafkaSession
	dirty   int
}

func newCommitter(batch int, interval time.Duration) *committer {
	return &committer{sessions: make(map[context.Context]*sessionMarks), batch: batch, interval: interval, stopCh: make(chan struct{}), done: make(chan struct{})}
}

func (c *committer) start() {
	c.startOnce.Do(func() { go c.run() })
}

func (c *committer) run() {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	defer close(c.done)
	for {
		select {
		case <-ticker.C:
			c.commit()
		case <-c.stopCh:
			c.commit()
			return
		}
	}
}

func (c *committer) mark(session kafkaSession, ctx fwkafka.MessageContext) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if session.Context().Err() != nil {
		return
	}
	session.MarkOffsetByContext(ctx)
	marks := c.sessions[session.Context()]
	if marks == nil {
		marks = &sessionMarks{session: session}
		c.sessions[session.Context()] = marks
	}
	marks.dirty++
	c.dirty++
	if c.dirty >= c.batch {
		c.commitLocked()
	}
}

func (c *committer) commit() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commitLocked()
}

func (c *committer) commitLocked() {
	if c.dirty == 0 {
		return
	}
	for key, marks := range c.sessions {
		marks.session.Commit()
		delete(c.sessions, key)
	}
	c.dirty = 0
}

func (c *committer) commitSession(session kafkaSession) {
	c.mu.Lock()
	defer c.mu.Unlock()
	marks := c.sessions[session.Context()]
	if marks == nil {
		return
	}
	marks.session.Commit()
	c.dirty -= marks.dirty
	delete(c.sessions, session.Context())
}

func (c *committer) stop() {
	c.start()
	c.stopOnce.Do(func() { close(c.stopCh) })
	<-c.done
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
