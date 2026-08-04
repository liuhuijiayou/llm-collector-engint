// Package consumer consumes and dispatches Lucario Kafka events.
package consumer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvrecover"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
	"github.com/vmihailenco/msgpack/v5"
)

// Retry 会阻塞当前 partition，直到 Redis 恢复或 Consumer 关闭。不能在固定
// 次数后把 Retry 降级成 Drop，否则框架推进 offset 后该增量将永久无法重放。
const (
	retryInitialDelay = 100 * time.Millisecond
	retryMaxDelay     = 5 * time.Second
)

type Consumer struct {
	consumer           fwkafka.KsKafkaConsumer
	handleKV           func(events.KafkaKVEventMessage, bool) events.Result
	handleMetrics      func(events.KafkaEngineMetricsEventMessage, bool) events.Result
	isLeader           func() bool
	closing            atomic.Bool
	started            chan struct{}
	done               chan struct{}
	stop               chan struct{}
	progressMu         sync.RWMutex
	expectedPartitions int
	partitionProgress  map[int32]kvrecover.PartitionProgress
}

func New(topic, group string, expectedPartitions int, isLeader func() bool, kv *kvcache.Service, metrics *enginemetrics.Service) (*Consumer, error) {
	if isLeader == nil {
		return nil, fmt.Errorf("isLeader is required")
	}
	if expectedPartitions <= 0 {
		return nil, fmt.Errorf("expectedPartitions must be positive")
	}
	c := &Consumer{
		handleKV:           kv.Handle,
		handleMetrics:      metrics.Handle,
		isLeader:           isLeader,
		started:            make(chan struct{}),
		done:               make(chan struct{}),
		stop:               make(chan struct{}),
		expectedPartitions: expectedPartitions,
		partitionProgress:  make(map[int32]kvrecover.PartitionProgress, expectedPartitions),
	}
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(fwkafka.ConsumerParameter{
		BizDif:               "public",
		Name:                 "lucario",
		Topic:                topic,
		GroupID:              group,
		ManualCommit:         true,
		ManualMark:           true,
		IsFirstConsumeOldest: true,
		ManualClaim: claim{
			dispatch: c.dispatch,
			begin:    c.beginPartition,
			complete: c.completePartition,
			mark: func(ctx fwkafka.MessageContext, session fwkafka.KSConsumerSession) {
				session.MarkOffsetByContext(ctx)
				// ManualCommit 会关闭框架的自动提交；同步 Commit 必须发生在
				// Redis Flush 成功之后，才能建立 Redis → Kafka 的提交顺序。
				session.Commit()
			},
		},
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

// Dispatch 处理一条 Kafka record。它保留给单测与诊断使用；Kafka offset 是否
// 可以推进由 dispatch 返回的第一个值决定，并由 claim 显式 Mark。
func (c *Consumer) Dispatch(value []byte) error {
	_, err := c.dispatch(value)
	return err
}

// dispatch 返回 shouldMark=true 仅表示这条消息可以推进 Kafka offset：业务 Ack
// 和明确的不可重试 Drop 可以推进；Retry 在成功前永远不能推进。
func (c *Consumer) dispatch(value []byte) (shouldMark bool, err error) {
	p := c.prepare(value)
	if p.dropErr != nil {
		return true, p.dropErr
	}
	delay := retryInitialDelay
	for attempt := 1; ; attempt++ {
		result := p.handle()
		switch result.Disposition {
		case events.Ack:
			// Redis 已成功并不代表此刻仍有权推进 Kafka offset。若 Flush 期间
			// lease 丢失，旧 leader 的本地 Cache/Cursor 可能已提交，但必须让
			// 新 leader 从稳定 Consumer Group 接续并根据 Redis cursor 判重。
			if !c.leaderActive() {
				return false, kvcache.ErrLeaderLeaseLost
			}
			return true, nil
		case events.Drop:
			if !c.leaderActive() {
				return false, kvcache.ErrLeaderLeaseLost
			}
			return true, result.Err
		case events.Retry:
			slog.Warn("retry Kafka event", "error", result.Err, "type", p.typeName, "attempt", attempt, "retry_after", delay)
		default:
			return false, fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
		}
		if !c.wait(delay) {
			return false, fmt.Errorf("abort retry on shutdown: %w", result.Err)
		}
		delay = min(delay*2, retryMaxDelay)
	}
}

func (c *Consumer) leaderActive() bool {
	return c.isLeader != nil && c.isLeader()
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
	envelope, err := events.DecodeMessage(value)
	if err != nil {
		return preparedEvent{dropErr: err}
	}
	switch envelope.Type {
	case events.TypeKV:
		var msg events.KafkaKVEventMessage
		if err := msgpack.Unmarshal(envelope.Event, &msg); err != nil {
			return preparedEvent{dropErr: fmt.Errorf("decode kv event: %w", err)}
		}
		if err := events.NormalizeTypedKVIdentity(&msg); err != nil {
			return preparedEvent{dropErr: err}
		}
		if err := msg.Validate(); err != nil {
			return preparedEvent{dropErr: err}
		}
		return preparedEvent{typeName: events.TypeKV, handle: func() events.Result { return c.handleKV(msg, c.isLeader()) }}
	case events.TypeEngineMetrics:
		var msg events.KafkaEngineMetricsEventMessage
		if err := msgpack.Unmarshal(envelope.Event, &msg); err != nil {
			return preparedEvent{dropErr: fmt.Errorf("decode engine metrics event: %w", err)}
		}
		if err := msg.Validate(); err != nil {
			return preparedEvent{dropErr: err}
		}
		return preparedEvent{typeName: events.TypeEngineMetrics, handle: func() events.Result { return c.handleMetrics(msg, c.isLeader()) }}
	default:
		return preparedEvent{dropErr: fmt.Errorf("unknown transport event type %q", envelope.Type)}
	}
}

func (c *Consumer) beginPartition(partition int32) {
	c.progressMu.Lock()
	defer c.progressMu.Unlock()
	if int(partition)+1 > c.expectedPartitions {
		slog.Error("Kafka partition exceeds configured count", "partition", partition, "configured_count", c.expectedPartitions)
		c.expectedPartitions = int(partition) + 1
	}
	state := c.partitionProgress[partition]
	state.Seen = true
	state.InFlight = true
	c.partitionProgress[partition] = state
}

func (c *Consumer) completePartition(partition int32, messageTime time.Time) {
	c.progressMu.Lock()
	defer c.progressMu.Unlock()
	state := c.partitionProgress[partition]
	state.Seen = true
	state.InFlight = false
	state.MessageTime = messageTime
	state.CompletedAt = time.Now()
	c.partitionProgress[partition] = state
}

func (c *Consumer) ProgressSnapshot() kvrecover.ProgressSnapshot {
	c.progressMu.RLock()
	defer c.progressMu.RUnlock()
	result := make(map[int32]kvrecover.PartitionProgress, len(c.partitionProgress))
	for partition, state := range c.partitionProgress {
		result[partition] = state
	}
	return kvrecover.ProgressSnapshot{ExpectedPartitions: c.expectedPartitions, Partitions: result}
}

type claim struct {
	dispatch func([]byte) (bool, error)
	begin    func(int32)
	complete func(int32, time.Time)
	mark     func(fwkafka.MessageContext, fwkafka.KSConsumerSession)
}

func (c claim) Consume(value []byte, ctx fwkafka.MessageContext, session fwkafka.KSConsumerSession) {
	if c.begin != nil {
		c.begin(ctx.Partition)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("drop Kafka event after handler panic", "panic", recovered, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
		}
	}()
	shouldMark, err := c.dispatch(value)
	if err != nil {
		message := "Kafka event handled with error"
		if !shouldMark {
			message = "Kafka event not committed"
		}
		slog.Error(message, "error", err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
	}
	if shouldMark && c.mark != nil {
		c.mark(ctx, session)
	}
	if shouldMark && c.complete != nil {
		c.complete(ctx.Partition, ctx.TimeStamp)
	}
}
