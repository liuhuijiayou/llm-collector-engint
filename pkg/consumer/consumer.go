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
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
	fwkafka "git.corp.kuaishou.com/infra/infra-framework-go.git/kafka"
	"github.com/vmihailenco/msgpack/v5"
)

// Retryable actor events use a bounded exponential backoff.
const (
	retryInitialDelay        = 100 * time.Millisecond
	retryMaxDelay            = 5 * time.Second
	engineMetricsActorShards = 100
)

type Consumer struct {
	consumer      fwkafka.KsKafkaConsumer
	handleKV      func(events.KafkaKVEventMessage, bool) events.Result
	handleMetrics func(events.KafkaEngineMetricsEventMessage, bool) events.Result
	isLeader      func() bool
	actors        *eventActorManager
	closing       atomic.Bool
	started       chan struct{}
	done          chan struct{}
}

func New(topic, group, bizdef string, isLeader func() bool, kv *kvcache.Service, metrics *enginemetrics.Service) (*Consumer, error) {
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
	c.actors = newEventActorManager(defaultActorConfig(), handlePrepared, c.leaderActive)
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(newConsumerParameter(topic, group, bizdef, c))
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return c, nil
}

func newConsumerParameter(topic, group, bizdef string, c *Consumer) fwkafka.ConsumerParameter {
	return fwkafka.ConsumerParameter{
		BizDif:               bizdef,
		Name:                 "lucario",
		Topic:                topic,
		GroupID:              group,
		ManualCommit:         false,
		ManualMark:           false,
		IsFirstConsumeOldest: true,
		// 自动提交回调没有 session context。关闭时要求框架停止继续投递已经
		// prefetched 的消息；已经进入 Actor mailbox 的任务由 Actor shutdown 排空。
		AbandonPrefetchedMessagesOnSessionDone: true,
		Claim: autoClaim{
			dispatch: c.dispatchAsync,
		},
	}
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
		closeErr = ctx.Err()
	}
	var startErr error
	select {
	case <-c.started:
		select {
		case <-c.done:
		case <-ctx.Done():
			startErr = ctx.Err()
		}
	default:
	}
	var actorErr error
	if c.actors != nil {
		actorErr = c.actors.Close(ctx)
	}
	return errors.Join(closeErr, startErr, actorErr)
}

// dispatchAsync makes a record committable once its bounded actor mailbox
// accepts ownership.
func (c *Consumer) dispatchAsync(value []byte) (shouldMark bool, err error) {
	if !c.leaderActive() {
		return false, kvcache.ErrLeaderLeaseLost
	}

	start := time.Now()
	eventType := ""
	defer perf.RecordCostUS(perf.MetricKafkaConsumeCostUS, start, func(bool) []perf.Tag {
		status := events.Retry.String()
		if shouldMark {
			status = events.Ack.String()
			if err != nil {
				status = events.Drop.String()
			}
		}
		return []perf.Tag{
			{Key: perf.TagEventType, Value: eventType},
			{Key: perf.TagStatus, Value: status},
		}
	})

	p := c.prepare(value)
	eventType = p.actorKey.eventType
	if p.dropErr != nil {
		return true, p.dropErr
	}
	if c.actors == nil {
		return false, fmt.Errorf("consumer: event actor manager is unavailable")
	}
	if err := c.actors.Submit(p); err != nil {
		return false, err
	}
	// Keep the pre-existing final lease fence. If the lease changed after the
	// enqueue, leave the record unmarked; a replay may duplicate the queued task,
	// which the cache operations are designed to tolerate.
	if !c.leaderActive() {
		return false, kvcache.ErrLeaderLeaseLost
	}
	return true, nil
}

// handlePrepared converts handler panics into a result for the actor's retry policy.
func handlePrepared(p preparedEvent) (result events.Result) {
	defer func() {
		if recovered := recover(); recovered != nil {
			disposition := events.Retry
			if p.actorKey.eventType == events.TypeEngineMetrics {
				disposition = events.Drop
			}
			result = events.Result{
				Disposition: disposition,
				Err:         fmt.Errorf("kafka event handler panic: %v", recovered),
			}
		}
	}()
	return p.handle()
}

func (c *Consumer) leaderActive() bool {
	return c.isLeader != nil && c.isLeader()
}

type preparedEvent struct {
	actorKey actorKey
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
			return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: fmt.Errorf("decode kv event: %w", err)}
		}
		if err := events.NormalizeTypedKVIdentity(&msg); err != nil {
			return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: err}
		}
		if err := msg.Validate(); err != nil {
			return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: err}
		}
		// 测试/诊断日志：默认 Debug 级别，避免污染生产日志。开启方式见
		// pkg/consumer/main_test.go 的 TestMain（LUCARIO_DEBUG_LOGS=1）。
		slog.Debug("prepared kv message",
			"instance", msg.InstanceName,
			"sequence", msg.Sequence,
			"payload_bytes", len(msg.Payload),
			"topic", string(msg.Topic))
		return preparedEvent{
			actorKey: kvActorKey(msg.InstanceName),
			handle:   func() events.Result { return c.handleKV(msg, c.isLeader()) },
		}
	case events.TypeEngineMetrics:
		var msg events.KafkaEngineMetricsEventMessage
		if err := msgpack.Unmarshal(envelope.Event, &msg); err != nil {
			return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: fmt.Errorf("decode engine metrics event: %w", err)}
		}
		if err := msg.Validate(); err != nil {
			return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: err}
		}
		slog.Debug("prepared engine metrics message",
			"cluster_name", msg.ClusterName,
			"pod_uid", msg.PodUID,
			"observed_at", msg.ObservedAt,
			"metric_families", len(msg.Metrics))
		return preparedEvent{
			actorKey: engineMetricsActorKey(msg.ClusterName, msg.PodUID, engineMetricsActorShards),
			handle:   func() events.Result { return c.handleMetrics(msg, c.isLeader()) },
		}
	default:
		return preparedEvent{actorKey: actorKey{eventType: envelope.Type}, dropErr: fmt.Errorf("unknown transport event type %q", envelope.Type)}
	}
}

// autoClaim 正常返回时，框架会 MarkMessage，并由 Kafka 后台协程周期性提交。
// 非 committable 结果必须 panic，阻止框架执行回调之后的无条件 MarkMessage；
// 框架的 consumeWithRecover 会捕获该 panic，进程关闭时该 offset 保持未提交。
type autoClaim struct {
	dispatch func([]byte) (bool, error)
}

func (c autoClaim) Consume(value []byte, ctx fwkafka.MessageContext) {
	shouldMark, err := c.dispatch(value)
	if err != nil {
		message := "Kafka event handled with error"
		if !shouldMark {
			message = "Kafka event not committed"
		}
		slog.Error(message, "error", err, "topic", ctx.Topic, "partition", ctx.Partition, "offset", ctx.Offset, "payload_bytes", len(value), "payload_sha256", fmt.Sprintf("%x", sha256.Sum256(value)))
	}
	if !shouldMark {
		panic(uncommittableEvent{err: err})
	}
}

type uncommittableEvent struct{ err error }

func (e uncommittableEvent) Error() string {
	if e.err == nil {
		return "Kafka event is not committable"
	}
	return "Kafka event is not committable: " + e.err.Error()
}
