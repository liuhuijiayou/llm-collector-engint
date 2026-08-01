// Package consumer consumes and dispatches Lucario Kafka events.
package consumer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/metrics"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
)

// 重试参数。Kafka 使用框架自动提交，Dispatch 阻塞会挡住同一分区后续消息，
// 因此重试必须有界：最坏累计退避约 10s 后放弃并按 Drop 处理。
const (
	retryInitialDelay = 100 * time.Millisecond
	retryMaxDelay     = 5 * time.Second
	retryMaxAttempts  = 6
)

type Consumer struct {
	consumer      fwkafka.KsKafkaConsumer
	handleKV      func(events.KafkaKVEventMessage, bool) events.Result
	handleMetrics func(events.KafkaKVEventMessage, bool) events.Result
	isLeader      func() bool
	closing       atomic.Bool
	started       chan struct{}
	done          chan struct{}
	stop          chan struct{}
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
		stop:          make(chan struct{}),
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
	// 关闭 stop 通道，唤醒仍在退避等待的 Dispatch，避免 Close 被重试拖住。
	close(c.stop)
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

// Dispatch 处理一条 Kafka record。Retry 结论在此有界退避重试，重试耗尽或收到
// Drop 时返回错误交由调用方记录日志；offset 提交仍由 Kafka 框架自动完成。
func (c *Consumer) Dispatch(value []byte) error {
	p := c.prepare(value)
	if p.dropErr != nil {
		return p.dropErr
	}
	delay := retryInitialDelay
	for attempt := 1; ; attempt++ {
		result := p.handle()
		switch result.Disposition {
		case events.Ack:
			return nil
		case events.Drop:
			return result.Err
		case events.Retry:
			if attempt >= retryMaxAttempts {
				return fmt.Errorf("drop after %d attempts: %w", attempt, result.Err)
			}
			slog.Warn("retry Kafka event", "error", result.Err, "type", p.typeName, "attempt", attempt, "retry_after", delay)
		default:
			return fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
		}
		if !c.wait(delay) {
			return fmt.Errorf("abort retry on shutdown: %w", result.Err)
		}
		delay = min(delay*2, retryMaxDelay)
	}
}

// wait 在退避期间等待，返回 false 表示 consumer 正在关闭、应放弃重试。
func (c *Consumer) wait(delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-c.stop:
		return false
	}
}

type preparedEvent struct {
	typeName string
	handle   func() events.Result
	dropErr  error
}

func (c *Consumer) prepare(value []byte) preparedEvent {
	// Layer A：解码 msgpack 传输信封并校验传输层不变量。
	msg, err := events.DecodeMessage(value)
	if err != nil {
		return preparedEvent{dropErr: err}
	}
	if err := msg.Validate(); err != nil {
		return preparedEvent{dropErr: err}
	}
	switch route := events.RouteOf(msg); route {
	case events.TypeKV:
		return preparedEvent{typeName: events.TypeKV, handle: func() events.Result { return c.handleKV(msg, c.isLeader()) }}
	case events.TypeMetrics:
		// 传输层当前不产出 metrics 事件；分支预留以保持路由结构完整。
		return preparedEvent{typeName: events.TypeMetrics, handle: func() events.Result { return c.handleMetrics(msg, c.isLeader()) }}
	default:
		return preparedEvent{dropErr: fmt.Errorf("unknown transport route %q", route)}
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
