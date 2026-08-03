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
)

var ErrLeaderLeaseLost = errors.New("leader lease is not active")

type Service struct {
	discovery *discovery.Discovery
	cursors   *cursor.Tracker
	cache     *Cache
	// sink 将内存变更同步落到 Redis。nil 表示未启用 Layer E，此时行为
	// 与引入 Layer E 之前完全一致。
	sink Sink
}

func New(discovery *discovery.Discovery) *Service {
	return &Service{
		discovery: discovery,
		cursors:   cursor.NewTracker(),
		cache:     NewCache(),
	}
}

// SetSink 注入 Layer E。必须在开始消费 Kafka 之前调用。
func (svc *Service) SetSink(sink Sink) { svc.sink = sink }

// Cache 暴露内存索引，供 Layer F 恢复时回填 snapshot。
func (svc *Service) Cache() *Cache { return svc.cache }

// Cursors 暴露 Layer C tracker，供 Layer F 恢复 cursor 状态。
func (svc *Service) Cursors() *cursor.Tracker { return svc.cursors }

// handleContext 聚合一条消息在 Layer B→C→D 处理链路中的共享数据，
// 避免各阶段重复传递原始消息、领域批次和 Cursor Key。
type handleContext struct {
	message   events.KafkaKVEventMessage
	batch     kvevent.KVEventBatch
	key       cursor.Key
	modelName string
	// isLeader 门控 Layer E 的 Redis 写入。
	//
	// Consumer 只在持有 lease 的 leader 上运行；处理期间一旦失租，本标记会让
	// flush 返回 Retry，禁止提交 cursor 和 Kafka offset。
	isLeader bool
}

// Handle 编排 Layer B→C→D：先解码领域事件，再用 Sequence Cursor 判断可信度，
// 最后应用到 Layer D。只有 Layer D 与 Layer E 都成功后才提交游标。
//
// isLeader 表示本 Pod 当前是否持有 leader lease。正常情况下只有 leader 会调用
// Handle；参数仍在每次处理时检查，以覆盖消息执行过程中失租的竞态窗口。
func (svc *Service) Handle(msg events.KafkaKVEventMessage, isLeader bool) events.Result {
	ctx, err := svc.decodeHandleContext(msg, isLeader)
	if err != nil {
		return handleDecodeError(msg, err)
	}

	model := svc.cache.getOrCreateModel(ctx.modelName)
	model.mutationMu.Lock()
	defer model.mutationMu.Unlock()
	clearBarrier, err := classifyClearBarrier(ctx.batch)
	if err != nil {
		return svc.handleInvalidClearBarrier(ctx, err)
	}

	evaluation := svc.cursors.Evaluate(ctx.key, msg.Sequence, clearBarrier)
	return svc.executeDecision(ctx, evaluation)
}

// decodeHandleContext 解码 Layer A 中的不透明 Payload，并根据实例名和
// attn_dp_rank 构造独立的 Sequence Cursor Key。
func (svc *Service) decodeHandleContext(msg events.KafkaKVEventMessage, isLeader bool) (handleContext, error) {
	batch, err := kvevent.DecodeBatch(msg.Payload)
	if err != nil {
		return handleContext{}, err
	}
	modelName := msg.ModelName
	if modelName == "" && svc.discovery != nil {
		if instance, ok := svc.discovery.GetInstance(msg.ClusterName, msg.PodUID); ok {
			modelName = instance.ModelName
		}
	}
	if err := validateModelName(modelName); err != nil {
		return handleContext{}, err
	}
	return handleContext{
		message:   msg,
		batch:     batch,
		modelName: modelName,
		isLeader:  isLeader,
		key: cursor.Key{
			ModelName:    modelName,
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

// handleClearBarrier 先计算清空 delta，Redis 成功后才清理 Layer D 并重置 Cursor。
// 任一步失败均返回 Retry，正式内存只暴露上一份已完整持久化的状态。
//
// 顺序必须保持 Stage → Redis → ClearRank → CommitClearBarrier。Redis 失败时不执行
// ClearRank，因此查询仍看到上一份已提交状态；重投可从同一基线生成相同 Drops。
func (svc *Service) handleClearBarrier(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	delta, err := svc.stageClearRank(ctx.key)
	if err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	delta.SeqHi = evaluation.Sequence
	delta.CursorState = cursor.StateHealthy.String()
	if err := svc.flush(ctx, delta); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	if _, err := svc.clearRank(ctx.key); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	if err := svc.cursors.CommitClearBarrier(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleApply 先计算连续批次的 delta，持久化成功后再应用 Layer D、提交 Cursor。
// 任一步失败都返回 Retry，保证内存与 LastSequence 只反映已完整持久化的数据。
//
// flush 必须在 CommitApply 之前，顺序不可颠倒：
//   - flush 成功、commit 失败：重投时判 DecisionApply，重走一遍（幂等，仅多一次写）；
//   - commit 成功、flush 失败：重投时判 DecisionDuplicate 直接 Ack，
//     那批 delta 将永久不进 Redis。
func (svc *Service) handleApply(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	prepared, err := svc.cache.prepareBatch(ctx.modelName, workerKeyFromCursor(ctx.key), ctx.batch)
	if err != nil {
		return svc.handleApplyError(ctx, err)
	}
	delta := prepared.delta
	delta.SeqHi = evaluation.Sequence
	delta.CursorState = cursor.StateHealthy.String()
	if err := svc.flush(ctx, delta); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	svc.cache.publishBatch(ctx.modelName, workerKeyFromCursor(ctx.key), prepared)
	if err := svc.cursors.CommitApply(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleSynthetic 应用 sequence=0 的合成事件，但不推进任何 Cursor。
// 它依旧修改了内存，因此同样必须持久化。
func (svc *Service) handleSynthetic(ctx handleContext) events.Result {
	prepared, err := svc.cache.prepareBatch(ctx.modelName, workerKeyFromCursor(ctx.key), ctx.batch)
	if err != nil {
		return svc.handleApplyError(ctx, err)
	}
	delta := prepared.delta
	// 合成事件不参与连续序列，不能把 0 写成持久化的 SeqHi，否则恢复后会把它
	// 当成可信基线。此处沿用当前已提交的游标快照。
	snapshot := svc.cursors.Snapshot(ctx.key)
	delta.SeqHi = snapshot.LastSequence
	delta.CursorState = snapshot.State.String()
	if err := svc.flush(ctx, delta); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	svc.cache.publishBatch(ctx.modelName, workerKeyFromCursor(ctx.key), prepared)
	return events.Result{Disposition: events.Ack}
}

// flush 把内存变更同步落到 Redis。
//
// 这是核心不变量 C ≤ R 的实现点：Consumer 使用 ManualMark，仅在 Handle 返回
// Ack/明确 Drop 后才标记 offset。因为 offset 一旦推进就无法回退，所以必须先把
// 数据钉在 Redis 里；若处理期间失租，则返回 Retry 且不提交 offset。
func (svc *Service) flush(ctx handleContext, delta StagedDelta) error {
	if svc.sink == nil {
		return nil
	}
	if !ctx.isLeader {
		return ErrLeaderLeaseLost
	}
	if err := svc.sink.Flush(delta); err != nil {
		slog.Error("persist kv delta to redis failed",
			"instance", ctx.message.InstanceName,
			"attn_dp_rank", ctx.batch.AttnDpRank,
			"sequence", ctx.message.Sequence,
			"err", err)
		return err
	}
	return nil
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

// clearRank 清理当前实例/rank 的全部 medium placement。清理并持久化成功后调用方才可
// CommitClearBarrier，将该流恢复为 Healthy。
func (svc *Service) clearRank(key cursor.Key) (StagedDelta, error) {
	model := svc.cache.getOrCreateModel(key.ModelName)
	svc.cache.publishClear(workerKeyFromCursor(key), model)
	return StagedDelta{}, nil
}

func (svc *Service) stageClearRank(key cursor.Key) (StagedDelta, error) {
	return svc.cache.StageClearRank(key.ModelName, workerKeyFromCursor(key))
}

func workerKeyFromCursor(key cursor.Key) WorkerKey {
	return WorkerKey{InstanceName: key.InstanceName, AttnDPRank: key.AttnDPRank}
}

// MatchPrefix 查询每个 worker/rank 对请求累计 PrefixHash 序列的最长连续命中。
func (svc *Service) MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult {
	return svc.cache.MatchPrefix(modelName, hashes)
}
