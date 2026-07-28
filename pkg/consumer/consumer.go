// Package consumer consumes and dispatches Lucario Kafka events.
package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/metrics"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

type Consumer struct {
	consumer      fwkafka.KsKafkaConsumer
	handleKV      func(events.KVEvent, bool)
	handleMetrics func(events.MetricsEvent, bool)
	isLeader      func() bool
	closing       atomic.Bool
	started       chan struct{}
	done          chan struct{}
}

func New(topic, group, bizdef string, isLeader func() bool, kv *kvcache.Service, metrics *metrics.Service) (*Consumer, error) {
	if isLeader == nil {
		return nil, fmt.Errorf("isLeader is required")
	}
	c := &Consumer{
		handleKV:      kv.Handle,
		handleMetrics: metrics.Handle,
		isLeader:      isLeader,
		started:       make(chan struct{}),
		done:          make(chan struct{}),
	}
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(fwkafka.ConsumerParameter{
		BizDif: bizdef, Name: "lucario", Topic: topic, GroupID: group,
		Claim: claim{dispatch: c.Dispatch},
	})
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return c, nil
}

func (c *Consumer) Start() error {
	close(c.started)
	defer close(c.done)
	c.consumer.Start()
	if c.closing.Load() {
		return nil
	}
	return fmt.Errorf("kafka consumer stopped unexpectedly")
}

func (c *Consumer) Started() <-chan struct{} {
	return c.started
}

func (c *Consumer) Close(ctx context.Context) error {
	c.closing.Store(true)
	closed := make(chan error, 1)
	go func() { closed <- c.consumer.Close() }()
	var closeErr error
	select {
	case closeErr = <-closed:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-c.started:
		select {
		case <-c.done:
			return closeErr
		case <-ctx.Done():
			return errors.Join(closeErr, ctx.Err())
		}
	default:
		return closeErr
	}
}

func (c *Consumer) Dispatch(value []byte) error {
	p := c.prepare(value)
	if p.dropErr != nil {
		return p.dropErr
	}
	p.handle()
	return nil
}

type preparedEvent struct {
	handle  func()
	dropErr error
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
		return preparedEvent{handle: func() { c.handleKV(*event.KV, c.isLeader()) }}
	case events.TypeMetrics:
		return preparedEvent{handle: func() { c.handleMetrics(*event.Metrics, c.isLeader()) }}
	default:
		return preparedEvent{dropErr: fmt.Errorf("unknown event type %q", event.Type)}
	}
}

type claim struct {
	dispatch func([]byte) error
}

func (c claim) Consume(value []byte, ctx fwkafka.MessageContext) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("drop Kafka event after handler panic", "panic", recovered, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
		}
	}()
	if err := c.dispatch(value); err != nil {
		slog.Error("drop Kafka event", "error", err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
	}
}
