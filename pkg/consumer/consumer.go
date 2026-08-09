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

// 同步处理路径中的 Retry 会阻塞当前 partition，直到处理成功或 Consumer 关闭。
// KV 生产路径改由 Instance Actor 异步执行，并使用独立的有限重试预算。
const (
	retryInitialDelay = 100 * time.Millisecond
	retryMaxDelay     = 5 * time.Second
)

type Consumer struct {
	consumer      fwkafka.KsKafkaConsumer
	handleKV      func(events.KafkaKVEventMessage, bool) events.Result
	handleMetrics func(events.KafkaEngineMetricsEventMessage, bool) events.Result
	isLeader      func() bool
	actors        *instanceActorManager
	closing       atomic.Bool
	started       chan struct{}
	done          chan struct{}
	stop          chan struct{}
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
		stop:          make(chan struct{}),
	}
	c.actors = newInstanceActorManager(defaultActorConfig(), c.handleActorEvent, c.leaderActive)
	consumer, err := fwkafka.NewKsKafkaConsumerWithParameter(newConsumerParameter(topic, group, bizdef, c))
	if err != nil {
		return nil, err
	}
	c.consumer = consumer
	return c, nil
}

func newConsumerParameter(topic, group, bizdef string, c *Consumer) fwkafka.ConsumerParameter {
	return fwkafka.ConsumerParameter{
		BizDif: bizdef, Name: "lucario", Topic: topic, GroupID: group,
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
	// 关闭 stop 通道，唤醒仍在退避等待的 Dispatch，避免 Close 被重试拖住。
	close(c.stop)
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

// Dispatch 处理一条 Kafka record。它保留给单测与诊断使用；正式 Kafka 回调
// 只有在 dispatch 返回 shouldMark=true 时才正常返回并进入框架自动提交。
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
	return c.dispatchPrepared(p)
}

// dispatchAsync is the production Kafka callback path. KV records become
// committable once a bounded InstanceName actor mailbox accepts ownership;
// Metrics retain their existing synchronous processing contract.
func (c *Consumer) dispatchAsync(value []byte) (shouldMark bool, err error) {
	p := c.prepare(value)
	if p.dropErr != nil {
		return true, p.dropErr
	}
	if p.typeName != events.TypeKV {
		return c.dispatchPrepared(p)
	}
	if !c.leaderActive() {
		return false, kvcache.ErrLeaderLeaseLost
	}
	if c.actors == nil {
		return false, fmt.Errorf("consumer: instance actor manager is unavailable")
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

func (c *Consumer) dispatchPrepared(p preparedEvent) (shouldMark bool, err error) {
	delay := retryInitialDelay
	for attempt := 1; ; attempt++ {
		result := handlePrepared(p)
		switch result.Disposition {
		case events.Ack:
			// 内存 Apply 成功并不代表此刻仍有权推进 Kafka offset。若处理期间
			// lease 丢失，旧 leader 的本地 Cache/Cursor 可能已提交，但必须让
			// 新 leader 从稳定 Consumer Group 接续。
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
			// 未知 disposition 属于程序错误，但自动提交模式下不能正常返回并
			// 让框架越过当前 offset。把它降级成同消息 Retry，持续暴露告警。
			result.Err = fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
			slog.Error("retry Kafka event with invalid disposition", "error", result.Err,
				"type", p.typeName, "attempt", attempt, "retry_after", delay)
		}
		if !c.wait(delay) {
			return false, fmt.Errorf("abort retry on shutdown: %w", result.Err)
		}
		delay = min(delay*2, retryMaxDelay)
	}
}

func (c *Consumer) handleActorEvent(event preparedEvent) events.Result {
	return handlePrepared(event)
}

// handlePrepared 把 handler panic 转换成 Retry。同步路径因此停留在当前
// partition；Actor 路径则使用自己的有限重试预算。
func handlePrepared(p preparedEvent) (result events.Result) {
	defer func() {
		if recovered := recover(); recovered != nil {
			result = events.Result{
				Disposition: events.Retry,
				Err:         fmt.Errorf("Kafka event handler panic: %v", recovered),
			}
		}
	}()
	return p.handle()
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
	typeName     string
	instanceName string
	handle       func() events.Result
	dropErr      error
}

func (c *Consumer) prepare(value []byte) preparedEvent {
	// Layer A：解码 msgpack 传输信封并校验传输层不变量。
	envelope, err := events.DecodeMessage(value)
	if err != nil {
		return preparedEvent{dropErr: err}
	}
	perf.Record(perf.MetricKafkaMsgCount, 1, perf.Tag{Key: perf.TagEventType, Value: envelope.Type})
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
		// 测试/诊断日志：默认 Debug 级别，避免污染生产日志。开启方式见
		// pkg/consumer/main_test.go 的 TestMain（LUCARIO_DEBUG_LOGS=1）。
		slog.Debug("prepared kv message",
			"instance", msg.InstanceName,
			"sequence", msg.Sequence,
			"payload_bytes", len(msg.Payload),
			"topic", string(msg.Topic))
		return preparedEvent{
			typeName: events.TypeKV, instanceName: msg.InstanceName,
			handle: func() events.Result { return c.handleKV(msg, c.isLeader()) },
		}
	case events.TypeEngineMetrics:
		var msg events.KafkaEngineMetricsEventMessage
		if err := msgpack.Unmarshal(envelope.Event, &msg); err != nil {
			return preparedEvent{dropErr: fmt.Errorf("decode engine metrics event: %w", err)}
		}
		if err := msg.Validate(); err != nil {
			return preparedEvent{dropErr: err}
		}
		slog.Debug("prepared engine metrics message",
			"cluster_name", msg.ClusterName,
			"pod_uid", msg.PodUID,
			"observed_at", msg.ObservedAt,
			"metric_families", len(msg.Metrics))
		return preparedEvent{typeName: events.TypeEngineMetrics, handle: func() events.Result { return c.handleMetrics(msg, c.isLeader()) }}
	default:
		return preparedEvent{dropErr: fmt.Errorf("unknown transport event type %q", envelope.Type)}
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
