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
	handleKV      func(events.KVEvent, bool) error
	handleMetrics func(events.MetricsEvent, bool) error
	isLeader      func() bool
	claim         *claim
	closing       atomic.Bool
}

func New(topic, group, bizdef string, partitionQueueCapacity int, isLeader func() bool, kv *kvcache.Service, metrics *metrics.Service) (*Consumer, error) {
	if partitionQueueCapacity <= 0 {
		return nil, fmt.Errorf("kafka partition queue capacity must be positive")
	}
	if isLeader == nil {
		return nil, fmt.Errorf("isLeader is required")
	}
	c := &Consumer{handleKV: kv.Handle, handleMetrics: metrics.Handle, isLeader: isLeader}
	c.claim = &claim{prepare: c.prepare, partitionQueueCapacity: partitionQueueCapacity}
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(fwkafka.ConsumerParameter{
		BizDif: bizdef, Name: "lucario", Topic: topic, GroupID: group,
		ManualClaim: c.claim, ManualCommit: false, ManualMark: false,
	})
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return c, nil
}

func (c *Consumer) Start() error {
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
	return err
}

func (c *Consumer) Dispatch(value []byte) error {
	p := c.prepare(value)
	if p.dropErr != nil {
		return p.dropErr
	}
	return p.handle()
}

type preparedEvent struct {
	typeName string
	handle   func() error
	dropErr  error
}

func (c *Consumer) prepare(value []byte) preparedEvent {
	var event events.Envelope
	if err := json.Unmarshal(value, &event); err != nil {
		return preparedEvent{dropErr: err}
	}
	if err := event.Validate(); err != nil {
		return preparedEvent{dropErr: err}
	}
	switch event.Type {
	case events.TypeKV:
		return preparedEvent{typeName: event.Type, handle: func() error { return c.handleKV(*event.KV, c.isLeader()) }}
	case events.TypeMetrics:
		return preparedEvent{typeName: event.Type, handle: func() error { return c.handleMetrics(*event.Metrics, c.isLeader()) }}
	default:
		return preparedEvent{dropErr: fmt.Errorf("unknown event type %q", event.Type)}
	}
}

type claim struct {
	prepare                func([]byte) preparedEvent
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

func (c *claim) process(value []byte, ctx fwkafka.MessageContext, session kafkaSession, event preparedEvent) bool {
	if event.dropErr != nil {
		slog.Error("drop Kafka event", "error", event.dropErr, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
		return true
	}
	delay := 100 * time.Millisecond
	attempt := 0
	for {
		err := event.handle()
		if err == nil {
			return true
		}
		attempt++
		slog.Error("retry Kafka event", "error", err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "attempt", attempt, "retry_after", delay)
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
}

type queuedEvent struct {
	preparedEvent
	value []byte
	ctx   fwkafka.MessageContext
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

		if !s.claim.process(event.value, event.ctx, s.session, event.preparedEvent) {
			return
		}
		<-s.slots
	}
}

func (c *claim) wait() {
	c.wg.Wait()
}

type kafkaSession interface {
	Context() context.Context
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
