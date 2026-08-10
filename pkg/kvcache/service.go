// Package kvcache defines the placeholder KV event service.
package kvcache

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
)

var ErrLeaderLeaseLost = errors.New("leader lease is not active")

// 编译期断言 *Service 实现 PrefixReader 接口。
var _ PrefixReader = (*Service)(nil)

// msgSampleInterval 是 KV msg 采样日志的打印间隔：每 N 条 msg 打一次。
// 第 0 条 msg 也会打印，用于确认解码与字段对齐。
const msgSampleInterval = 1000

// msgSampleMaxWorkers / msgSampleMaxPrefixes 限制单条采样日志的体积：
// 每个模型最多打印这么多个 worker，每个 worker 最多打印这么多前缀。
const (
	msgSampleMaxWorkers  = 3
	msgSampleMaxPrefixes = 5
)

// totalKVMsgsHandled 累计已处理的 KV msg 数，供采样日志做边界判定。
var totalKVMsgsHandled atomic.Int64

// InstanceLookup 抽象 discovery 的实例查询能力，使 Service 可在测试中注入桩。
// 生产实现由 *discovery.Discovery 提供。
type InstanceLookup interface {
	GetInstance(clusterName, podUID string) (discovery.Instance, bool)
}

type Service struct {
	discovery InstanceLookup
	cursors   *cursor.Tracker
	cache     *Cache
}

func New(discovery *discovery.Discovery) *Service {
	return &Service{
		discovery: discovery,
		cursors:   cursor.NewTracker(),
		cache:     NewCache(),
	}
}

// NewWithLookup 用自定义 InstanceLookup 构造 Service，主要用于不依赖 Kubernetes
// 的集成与性能测试：调用方可注入一个桩，按 (ClusterName, PodUID) 返回预置实例。
func NewWithLookup(lookup InstanceLookup) *Service {
	return &Service{
		discovery: lookup,
		cursors:   cursor.NewTracker(),
		cache:     NewCache(),
	}
}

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
	// modelKey 在 modelName 基础上携带从实例标签推断出的 Worker 角色，
	// 用于按 (ModelName, Role) 分片访问 Layer D 内存索引。
	modelKey ModelKey
	// isLeader 门控内存写入。Consumer 只在持有 lease 的 leader 上运行；
	// 处理消息前一旦发现失租就返回 Retry，禁止提交 Kafka offset。
	isLeader bool
}

// Handle 编排 Layer B→C→D：先解码领域事件，再用 Sequence Cursor 判断可信度，
// 最后应用到 Layer D。内存 batch 成功后提交游标。
//
// isLeader 表示本 Pod 当前是否持有 leader lease。正常情况下只有 leader 会调用
// Handle；参数仍在每次处理时检查，以覆盖消息执行过程中失租的竞态窗口。
func (svc *Service) Handle(msg events.KafkaKVEventMessage, isLeader bool) events.Result {
	ctx, err := svc.decodeHandleContext(msg, isLeader)
	if err != nil {
		return handleDecodeError(msg, err)
	}
	if !ctx.isLeader {
		return events.Result{Disposition: events.Retry, Err: ErrLeaderLeaseLost}
	}
	perf.Record(perf.MetricKVEventCount, len(ctx.batch.Events),
		perf.Tag{Key: perf.TagModel, Value: ctx.modelName}, roleTag(ctx.modelKey.Role))

	// 采样 defer 先于锁 defer 注册，故在 LIFO 顺序中最后执行：此时 model 与
	// worker 锁均已释放，sampleKVMsg 可以安全地读任意 worker 的状态。
	var evaluation cursor.Evaluation
	var result events.Result
	defer func() {
		svc.sampleKVMsg(ctx, evaluation, result)
	}()

	model := svc.cache.getOrCreateModel(ctx.modelKey)
	worker := workerKeyFromCursor(ctx.key)
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()
	state := model.getOrCreateWorker(worker)
	state.mu.Lock()
	defer state.mu.Unlock()
	clearBarrier, err := classifyClearBarrier(ctx.batch)
	if err != nil {
		result = svc.handleInvalidClearBarrier(ctx, err)
		return result
	}

	evaluation = svc.cursors.Evaluate(ctx.key, msg.Sequence, clearBarrier)
	result = svc.executeDecision(ctx, evaluation)
	slog.Debug("handled kv event",
		"instance", ctx.message.InstanceName,
		"sequence", ctx.message.Sequence,
		"kv_events", len(ctx.batch.Events),
		"attn_dp_rank", ctx.batch.AttnDpRank,
		"model", ctx.modelName,
		"role", ctx.modelKey.Role,
		"decision", evaluation.Decision.String(),
		"disposition", result.Disposition)
	return result
}

// sampleKVMsg 按每 msgSampleInterval 条 msg 采样一次，打印 msg 信息和当前
// 内存 KV Cache 的样本状态。第 0 条 msg 也会打印，用于启动后确认解码对齐。
func (svc *Service) sampleKVMsg(ctx handleContext, evaluation cursor.Evaluation, result events.Result) {
	prev := totalKVMsgsHandled.Load()
	total := totalKVMsgsHandled.Add(1)
	if prev != 0 && prev/msgSampleInterval == total/msgSampleInterval {
		return
	}
	workers := svc.cache.sampleWorkers(ctx.modelKey, msgSampleMaxWorkers, msgSampleMaxPrefixes)
	slog.Info("kv msg sample",
		"total_msgs", total,
		"instance", ctx.message.InstanceName,
		"cluster_name", ctx.message.ClusterName,
		"pod_uid", ctx.message.PodUID,
		"sequence", ctx.message.Sequence,
		"attn_dp_rank", ctx.batch.AttnDpRank,
		"model", ctx.modelName,
		"role", ctx.modelKey.Role,
		"kv_events", len(ctx.batch.Events),
		"decision", evaluation.Decision.String(),
		"disposition", result.Disposition.String(),
		"cache_workers", workers)
}

// decodeHandleContext 解码 Layer A 中的不透明 Payload，并根据实例名和
// attn_dp_rank 构造独立的 Sequence Cursor Key。
func (svc *Service) decodeHandleContext(msg events.KafkaKVEventMessage, isLeader bool) (handleContext, error) {
	batch, err := kvevent.DecodeBatch(msg.Payload)
	if err != nil {
		return handleContext{}, err
	}
	// 模型名称与真实 PodIP 都不在 Kafka 信封中携带，统一通过 discovery 按
	// (ClusterName, PodUID) 反查。WorkerKey.PodIP 必须是真实 IP（与 gRPC
	// CacheCandidate.pod_ip 一致），Role 由 instanceFromPod 在发现时一次性
	// 填好，这里直接读字段，不再每条消息都解析标签或拆 Address。
	modelName := ""
	role := ScheduleRoleUnspecified
	workerPodIP := ""
	if svc.discovery != nil {
		if instance, ok := svc.discovery.GetInstance(msg.ClusterName, msg.PodUID); ok {
			modelName = instance.ModelName
			role = instance.Role
			workerPodIP = instance.PodIP
		}
	}
	if role == ScheduleRoleUnspecified && (msg.ClusterName != "" || msg.PodUID != "") {
		slog.Warn("use unspecified schedule role for KV worker",
			"cluster_name", msg.ClusterName,
			"pod_uid", msg.PodUID,
			"instance_name", msg.InstanceName,
			"model_name", modelName)
	}
	if err := validateModelName(modelName); err != nil {
		return handleContext{}, err
	}
	if workerPodIP == "" {
		return handleContext{}, fmt.Errorf("kvcache: discovery returned empty pod ip for cluster=%s pod_uid=%s", msg.ClusterName, msg.PodUID)
	}
	// 测试/诊断日志：记录 msg 里 KV Event 数量、attn_dp_rank、model、role 等信息，
	// 便于在测试中验证 batch 解码、role 推断是否正确。默认 Debug 级别，开启方式见
	// pkg/kvcache/main_test.go 的 TestMain（LUCARIO_DEBUG_LOGS=1）。
	slog.Debug("decoded kv batch from msg",
		"instance", msg.InstanceName,
		"sequence", msg.Sequence,
		"kv_events", len(batch.Events),
		"attn_dp_rank", batch.AttnDpRank,
		"model", modelName,
		"role", role,
		"worker_pod_ip", workerPodIP,
		"payload_bytes", len(msg.Payload))
	return handleContext{
		message:   msg,
		batch:     batch,
		modelName: modelName,
		modelKey:  ModelKey{ModelName: modelName, Role: role},
		isLeader:  isLeader,
		key: cursor.Key{
			ModelName: modelName,
			PodIP:     workerPodIP,
			RankID:    batch.AttnDpRank,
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
		// Duplicate 表示该序号已经成功处理过；Stale 只保留给非法数据等显式错误，
		// Gap 本身不会再进入 Stale。两者都 Ack，避免阻塞同一 Kafka 分区。
		return events.Result{Disposition: events.Ack}
	case cursor.DecisionGap:
		// 当前序号不连续。记录缺失范围后仍应用本批事件，并在内存成功后
		// 直接把 Cursor 推进到当前序号。
		return svc.handleGap(ctx, evaluation)
	case cursor.DecisionBaseline:
		// 启动后没有持久化 Cursor 可供判断此前是否缺消息。第一条观察到的
		// placement 直接作为本地基线，不产生无法证实的 Gap 告警。
		return svc.handleApply(ctx, evaluation)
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

// handleGap 记录缺失序号范围，然后按 best-effort placement 语义照常应用当前批次。
// 丢失的 Store 可能造成 false negative，丢失的 Remove 由 placement TTL 后续收敛；
// Cursor 在内存 batch 成功后直接跳到当前序号。
func (svc *Service) handleGap(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	snapshot := svc.cursors.Snapshot(ctx.key)
	slog.Warn("kv sequence gap: apply received batch and advance best-effort cursor",
		"instance", ctx.message.InstanceName, "attn_dp_rank", ctx.batch.AttnDpRank,
		"last_sequence", snapshot.LastSequence,
		"received_sequence", ctx.message.Sequence,
		"missing_start", evaluation.MissingStart, "missing_end", evaluation.MissingEnd)
	return svc.handleApply(ctx, evaluation)
}

// handleClearBarrier 直接清理正式内存并重置 Cursor。Redis 已退出事件热路径，
// 周期性完整快照会异步捕获清理后的状态。
func (svc *Service) handleClearBarrier(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	model := svc.cache.getOrCreateModel(ctx.modelKey)
	state := model.getOrCreateWorker(workerKeyFromCursor(ctx.key))
	state.clearLocked(ctx.modelName, workerKeyFromCursor(ctx.key))
	if err := svc.cursors.CommitClearBarrier(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleApply 在一次内存写锁内直接应用完整 batch，再推进内存 Cursor。
// Redis 已退出事件热路径；进程崩溃后由最近一次周期快照近似恢复。
func (svc *Service) handleApply(ctx handleContext, evaluation cursor.Evaluation) events.Result {
	model := svc.cache.getOrCreateModel(ctx.modelKey)
	state := model.getOrCreateWorker(workerKeyFromCursor(ctx.key))
	if err := svc.cache.applyBatchDirectLocked(workerKeyFromCursor(ctx.key), ctx.batch, state); err != nil {
		return svc.handleApplyError(ctx, err)
	}
	if err := svc.cursors.CommitApply(evaluation); err != nil {
		return events.Result{Disposition: events.Retry, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

// handleSynthetic 应用 sequence=0 的合成事件，但不推进任何 Cursor。
func (svc *Service) handleSynthetic(ctx handleContext) events.Result {
	model := svc.cache.getOrCreateModel(ctx.modelKey)
	state := model.getOrCreateWorker(workerKeyFromCursor(ctx.key))
	if err := svc.cache.applyBatchDirectLocked(workerKeyFromCursor(ctx.key), ctx.batch, state); err != nil {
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

func workerKeyFromCursor(key cursor.Key) WorkerKey {
	return WorkerKey{PodIP: key.PodIP, RankID: key.RankID}
}

// MatchPrefix 返回每个 worker/rank 对请求 PrefixHash 序列的最长连续命中。
func (svc *Service) MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult {
	return svc.cache.MatchPrefix(modelName, hashes)
}

// ListBlocks 枚举指定范围内 Worker 持有的全部 Block 明细，直接委托给 Cache。
func (svc *Service) ListBlocks(query BlockQuery) (BlockQueryResult, error) {
	return svc.cache.ListBlocks(query)
}

// queryConcurrency 是 MatchPrefixByRole 并行执行二分查找的协程数。
// 5 个协程足够覆盖常见模型规模，避免为小模型也拉起过多 goroutine。
const queryConcurrency = 5

// MatchPrefixByRole 按角色查询候选 Worker 的 KV Cache 精准命中。
//
// 行为约定：
//   - modelName 必须存在：按 (ModelName, Role) 找不到任何模型分片时返回
//     ErrModelNotFound，便于调用方区分「模型尚未注册」与「命中为零」。
//   - role 未指定（ScheduleRoleUnspecified）时同时遍历 PD 与 Prefill 两个分片，
//     覆盖 PD 分离场景下调度器不预先区分角色的情况。
//   - candidates 非空时按 (PodIP, RankID) 精确查找对应 WorkerState，结果顺序
//     与 candidates 一致；candidates 为空时枚举模型下全部 worker 返回每个
//     worker 的命中情况。
//   - 查询分 5 个 goroutine 并行执行二分查找，单 Worker 读由 WorkerState.mu
//     保护，无需 lifecycleMu 读锁。
func (svc *Service) MatchPrefixByRole(modelName string, role ScheduleRole, hashes []PrefixHash, candidates []CacheCandidate) (CacheMatchResult, error) {
	start := time.Now()
	if err := validateModelName(modelName); err != nil {
		return CacheMatchResult{}, err
	}

	// role 未指定 → 覆盖 PD 与 Prefill 两个分片；否则只查指定角色。
	var modelKeys []ModelKey
	if role == ScheduleRoleUnspecified {
		modelKeys = []ModelKey{
			{ModelName: modelName, Role: ScheduleRolePD},
			{ModelName: modelName, Role: ScheduleRolePrefill},
		}
	} else {
		modelKeys = []ModelKey{{ModelName: modelName, Role: role}}
	}

	var models []*ModelCache
	for _, key := range modelKeys {
		if model, ok := svc.cache.findModel(key); ok {
			models = append(models, model)
		}
	}
	if len(models) == 0 {
		slog.Info("query cache matches by role",
			"model", modelName, "role", role,
			"block_hashes", len(hashes), "candidates", len(candidates),
			"matched_instances", 0, "elapsed_ms", time.Since(start).Milliseconds())
		return CacheMatchResult{}, fmt.Errorf("%w: %q", ErrModelNotFound, modelName)
	}

	// 空 hashes 直接返回：matches 槽位已预填候选信息。
	if len(hashes) == 0 {
		matches := make([]CacheMatch, len(candidates))
		for i, c := range candidates {
			matches[i] = CacheMatch{PodIP: c.PodIP, RankID: c.RankID}
		}
		slog.Info("query cache matches by role",
			"model", modelName, "role", role,
			"block_hashes", 0, "candidates", len(candidates),
			"matched_instances", 0, "elapsed_ms", time.Since(start).Milliseconds())
		return CacheMatchResult{Matches: matches}, nil
	}

	type queryTarget struct {
		state *WorkerState
		key   WorkerKey
	}

	var targets []queryTarget
	matches := make([]CacheMatch, 0, max(len(candidates), len(models)*4))
	resultIndex := make(map[WorkerKey]int, max(len(candidates), 8))

	if len(candidates) > 0 {
		// 按候选精确查找：每个候选在命中的模型里取其 WorkerState。
		for i, c := range candidates {
			wk := WorkerKey{PodIP: c.PodIP, RankID: c.RankID}
			if _, exists := resultIndex[wk]; !exists {
				resultIndex[wk] = i
				matches = append(matches, CacheMatch{PodIP: c.PodIP, RankID: c.RankID})
			}
			for _, model := range models {
				if state, ok := model.findWorker(wk); ok {
					targets = append(targets, queryTarget{state: state, key: wk})
					break
				}
			}
		}
	} else {
		// 候选为空：枚举模型下全部 worker，按 (PodIP, RankID) 去重。
		seen := make(map[WorkerKey]struct{})
		for _, model := range models {
			model.workers.Range(func(k, v any) bool {
				wk := k.(WorkerKey)
				if _, exists := seen[wk]; exists {
					return true
				}
				seen[wk] = struct{}{}
				idx := len(matches)
				matches = append(matches, CacheMatch{PodIP: wk.PodIP, RankID: wk.RankID})
				resultIndex[wk] = idx
				targets = append(targets, queryTarget{state: v.(*WorkerState), key: wk})
				return true
			})
		}
	}

	if len(targets) == 0 {
		slog.Info("query cache matches by role",
			"model", modelName, "role", role,
			"block_hashes", len(hashes), "candidates", len(candidates),
			"matched_instances", 0, "elapsed_ms", time.Since(start).Milliseconds())
		return CacheMatchResult{Matches: matches}, nil
	}

	// 5 个 goroutine 并行执行二分查找。
	groups := queryConcurrency
	if groups > len(targets) {
		groups = len(targets)
	}
	if groups < 1 {
		groups = 1
	}

	matched := make([]int, len(targets))
	var wg sync.WaitGroup
	for i := 0; i < groups; i++ {
		lo, hi := i*len(targets)/groups, (i+1)*len(targets)/groups
		wg.Add(1)
		go func(slice []queryTarget, base int) {
			defer wg.Done()
			for j, t := range slice {
				matchedCount, _ := longestPrefixMatch(t.state, hashes)
				matched[base+j] = matchedCount
			}
		}(targets[lo:hi], lo)
	}
	wg.Wait()

	total := len(hashes)
	anyHit := false
	for i, t := range targets {
		idx, ok := resultIndex[t.key]
		if !ok {
			continue
		}
		if matched[i] > matches[idx].MatchedBlocks {
			matches[idx].MatchedBlocks = matched[i]
			matches[idx].HitRate = float64(matched[i]) / float64(total)
		}
		if matched[i] > 0 {
			anyHit = true
		}
	}

	matchedInstances := 0
	if anyHit {
		matchedInstances = 1
	}
	slog.Info("query cache matches by role",
		"model", modelName, "role", role,
		"block_hashes", len(hashes), "candidates", len(candidates),
		"matched_instances", matchedInstances, "elapsed_ms", time.Since(start).Milliseconds())
	return CacheMatchResult{Matches: matches}, nil
}
