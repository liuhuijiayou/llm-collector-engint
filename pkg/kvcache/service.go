// Package kvcache defines the placeholder KV event service.
package kvcache

import (
	"errors"
	"fmt"
	"log/slog"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

type Service struct {
	redis     *redis.Client
	discovery *discovery.Discovery
	cursors   *cursor.Tracker
	cache     *Cache
}

func New(redis *redis.Client, discovery *discovery.Discovery) *Service {
	return &Service{
		redis:     redis,
		discovery: discovery,
		cursors:   cursor.NewTracker(),
		cache:     NewCache(),
	}
}

// handleContext 聚合一条消息在 Layer B→C→D 处理链路中的共享数据，
// 避免各阶段重复传递原始消息、领域批次和 Cursor Key。
type handleContext struct {
	message events.KafkaKVEventMessage
	batch   kvevent.KVEventBatch
	key     cursor.Key
}

// Handle 编排 Layer B→C→D：先解码领域事件，再用 Sequence Cursor 判断可信度，
// 最后应用到 Layer D。只有 Layer D 成功后才提交游标。
//
// isLeader 表示本 Pod 当前是否持有 leader lease。Layer C/D 仅操作本地内存状态，
// 所有副本都必须应用，否则一旦成为 leader 会出现状态空洞；该参数留给 Layer E
// （Redis Sink）落地后用于门控外部写入副作用。
func (svc *Service) Handle(msg events.KafkaKVEventMessage, isLeader bool) events.Result {
	ctx, err := decodeHandleContext(msg)
	if err != nil {
		return handleDecodeError(msg, err)
	}

	clearBarrier, err := classifyClearBarrier(ctx.batch)
	if err != nil {
		return svc.handleInvalidClearBarrier(ctx, err)
	}

	evaluation := svc.cursors.Evaluate(ctx.key, msg.Sequence, clearBarrier)
	return svc.executeDecision(ctx, evaluation)
}

// decodeHandleContext 解码 Layer A 中的不透明 Payload，并根据实例名和
// attn_dp_rank 构造独立的 Sequence Cursor Key。
func decodeHandleContext(msg events.KafkaKVEventMessage) (handleContext, error) {
	batch, err := kvevent.DecodeBatch(msg.Payload)
	if err != nil {
		return handleContext{}, err
	}
	return handleContext{
		message: msg,
		batch:   batch,
		key: cursor.Key{
			InstanceName: msg.InstanceName,
			AttnDPRank:   batch.AttnDpRank,
		},
	}, nil
}

// handleDecodeError 记录不可重试的协议/数据解码错误，并返回 Drop 以推进
// Kafka offset，避免损坏消息永久阻塞分区。
func handleDecodeError(msg events.KafkaKVEventMessage, err error) events.Result {
	slog.Error("drop kv batch: decode failed",
		"instance", msg.InstanceName, "sequence", msg.Sequence, "err", err)
	return events.Result{Disposition: events.Drop, Err: err}
}

// classifyClearBarrier 校验 AllBlocksCleared 的 clear barrier（清空屏障）语义：
// 它必须是 batch 中唯一的事件。返回 true 表示合法清空屏障；混合事件返回协议错误。
func classifyClearBarrier(batch kvevent.KVEventBatch) (bool, error) {
	containsClear := false
	for _, event := range batch.Events {
		if event.Kind == kvevent.KindAllBlocksCleared {
			containsClear = true
		}
	}
	if containsClear && len(batch.Events) != 1 {
		return false, fmt.Errorf("AllBlocksCleared must be the only event in a batch")
	}
	return containsClear, nil
}

// handleInvalidClearBarrier 将存在歧义的事件流标记为 Stale，并返回 Drop。
// 后续普通增量会被忽略，直到收到合法的 AllBlocksCleared 清空屏障。
func (svc *Service) handleInvalidClearBarrier(ctx handleContext, err error) events.Result {
	evaluation := svc.cursors.MarkInvalidClearBarrier(ctx.key, ctx.message.Sequence)
	slog.Error("ignore invalid clear barrier and mark stream stale",
		"instance", ctx.message.InstanceName, "attn_dp_rank", ctx.batch.AttnDpRank,
		"sequence", ctx.message.Sequence, "decision", evaluation.Decision, "err", err)
	return events.Result{Disposition: events.Drop, Err: err}
}

// executeDecision 将 Layer C 的游标决策映射为 Layer D 操作和 Kafka disposition。
// Duplicate/Stale 直接 Ack，其余需要副作用的决策交给专用处理函数。
func (svc *Service) executeDecision(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	switch evaluation.Decision {
	case cursor.DecisionDuplicate, cursor.DecisionStale:
		// Duplicate 表示该序号已经成功处理过；Stale 表示当前事件流因 Gap 不再可信。
		// 两者都不应用到 Layer D，也不推进 Cursor，但需要 Ack 以继续寻找恢复用的清空屏障，
		// 并避免阻塞同一 Kafka 分区中的其他 rank。
		return events.Result{Disposition: events.Ack}
	case cursor.DecisionGap:
		// 当前序号不连续。Tracker 已将该流标记为 Stale，由 handleGap 记录缺失范围后 Ack。
		return svc.handleGap(ctx, evaluation)
	case cursor.DecisionClearBarrier:
		// 独立的 AllBlocksCleared 是可信重置点：先清空 Layer D，再重置 Cursor 并恢复 Healthy。
		return svc.handleClearBarrier(ctx, evaluation)
	case cursor.DecisionApply:
		// 序号连续且流处于 Healthy：先应用领域事件，成功后再推进 Cursor。
		return svc.handleApply(ctx, evaluation)
	case cursor.DecisionSynthetic:
		// sequence=0 的合成事件可应用，但不属于连续序列，因此不能推进 Cursor。
		return svc.handleSynthetic(ctx)
	default:
		// 未识别的决策属于程序错误。Drop 当前消息，避免执行未定义的副作用。
		return events.Result{
			Disposition: events.Drop,
			Err:         fmt.Errorf("unexpected cursor decision %d", evaluation.Decision),
		}
	}
}

// handleGap 记录缺失序号范围。Tracker 已将该流标记为 Stale；这里返回 Ack
// 继续消费，以便寻找恢复用的 clear barrier，并避免阻塞同分区内其他 rank。
func (svc *Service) handleGap(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	snapshot := svc.cursors.Snapshot(ctx.key)
	slog.Error("kv sequence gap or missing initialization clear barrier: stream marked stale",
		"instance", ctx.message.InstanceName, "attn_dp_rank", ctx.batch.AttnDpRank,
		"last_sequence", snapshot.LastSequence,
		"received_sequence", ctx.message.Sequence,
		"missing_start", evaluation.MissingStart, "missing_end", evaluation.MissingEnd)
	return events.Result{Disposition: events.Ack}
}

// handleClearBarrier 先清空 Layer D 中该 rank 的旧状态，再重置 Cursor。
// 清空或提交失败均返回 Retry，确保游标不会在旧状态清理成功前恢复 Healthy。
func (svc *Service) handleClearBarrier(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	if err := svc.clearRank(ctx.key); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	if err := svc.cursors.CommitClearBarrier(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleApply 先把连续批次应用到 Layer D，再提交 Cursor。
// 任一步失败都返回 Retry，保证 LastSequence 仅表示已成功应用的数据。
func (svc *Service) handleApply(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	if err := svc.applyBatch(ctx.key, ctx.batch); err != nil {
		return svc.handleApplyError(ctx, err)
	}
	if err := svc.cursors.CommitApply(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleSynthetic 应用 sequence=0 的合成事件，但不推进任何 Cursor。
func (svc *Service) handleSynthetic(ctx handleContext) events.Result {
	if err := svc.applyBatch(ctx.key, ctx.batch); err != nil {
		return svc.handleApplyError(ctx, err)
	}
	return events.Result{Disposition: events.Ack}
}

// handleApplyError 将不可重试的 Layer D 数据错误转换为 Stale + Drop；
// 其他潜在临时错误仍返回 Retry，且 Cursor 不推进。
func (svc *Service) handleApplyError(ctx handleContext, err error) events.Result {
	if errors.Is(err, ErrParentConflict) || errors.Is(err, ErrInvalidEvent) {
		svc.cursors.MarkStale(ctx.key)
		slog.Error("drop invalid kv cache batch and mark stream stale",
			"instance", ctx.message.InstanceName,
			"attn_dp_rank", ctx.batch.AttnDpRank,
			"sequence", ctx.message.Sequence,
			"err", err)
		return events.Result{Disposition: events.Drop, Err: err}
	}
	return events.Result{Disposition: events.Retry, Err: err}
}

// applyBatch 是 Layer D 的同步写入边界。Cache 成功返回后，调用方才可提交 Cursor。
func (svc *Service) applyBatch(key cursor.Key, batch kvevent.KVEventBatch) error {
	return svc.cache.ApplyBatch(workerKeyFromCursor(key), batch)
}

// clearRank 清理当前实例/rank 的全部 medium placement。清理成功后调用方才可
// CommitClearBarrier，将该流恢复为 Healthy。
func (svc *Service) clearRank(key cursor.Key) error {
	return svc.cache.ClearRank(workerKeyFromCursor(key))
}

func workerKeyFromCursor(key cursor.Key) WorkerKey {
	return WorkerKey{InstanceName: key.InstanceName, AttnDPRank: key.AttnDPRank}
}

// MatchPrefix 查询每个 worker/rank 对请求累计 PrefixHash 序列的最长连续命中。
func (svc *Service) MatchPrefix(hashes []PrefixHash) PrefixMatchResult {
	return svc.cache.MatchPrefix(hashes)
}
