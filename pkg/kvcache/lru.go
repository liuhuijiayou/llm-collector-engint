package kvcache

import (
	"context"
	"log/slog"
	"sort"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
)

// Worker 级 LRU 淘汰（高水位 + 滞回）。
//
// # 动机
//
// TTL mark-sweep 只回收「Remove 丢失」留下的孤立子树，它假设 Worker 自己会通过
// BlockRemoved 上报引擎侧的真实淘汰。但 Worker 下线、实例被重建或事件流整体
// 停更时，它的全部 PrefixHash 会原样留在内存里，长期累积会逼近内存上限。
// 需要一条按 Worker 粒度整体释放的兜底路径。
//
// # LRU 序的定义
//
// Worker 的 lastAccess 由两类活跃信号刷新（见 cache.go WorkerState 注释）：
//
//   - 查询接口命中：longestPrefixMatch 是 MatchPrefix / MatchPrefixByRole
//     读取 Worker 状态的唯一入口，至少命中一个 block 才视为活跃——
//     未命中的扫描只是路过，不构成访问；
//   - 事件写入：仍在上报 BlockStored/BlockRemoved 的 Worker 显然存活。
//
// 进程启动以来从未被访问的 Worker（lastAccess 为零值，例如启动恢复回填后
// 尚未有任何读写）视为最久未访问，排在淘汰队列最前。
//
// # 水位与滞回
//
// 每轮检查复用周期统计（StartStatsLogger）采集到的全局 hash 块数 total：
//
//	total <= maxHashes (x)      → 本轮不做任何事
//	total >  maxHashes (x)      → 按 LRU 序逐个清空 Worker 的 hash 存储，
//	                              直到 total <= maxHashes-margin (x-a)
//
// margin (a) 是滞回带：没有它，块数在高水位附近抖动会导致每轮都触发小规模
// 淘汰，刚清空的 Worker 又立刻被新事件重建，形成抖动。一次性清到 x-a 让
// 两次淘汰之间有 a 个块的缓冲。
//
// # 淘汰语义
//
// 淘汰只清空 Worker 的 prefixes（hash 存储），不从 workers 索引中删除
// WorkerState，也不触碰 Sequence Cursor：该 Worker 后续到达的事件会被正常
// 应用，hash 存储随之重建。前缀链被截断的后果与 ClearRank 相同——
// longestPrefixMatch 的匹配长度可能缩水，引擎重算缺失部分，只损失性能，
// 不影响输出正确性。
//
// # 与热路径的关系
//
// 本机制挂在 StartStatsLogger 的周期 tick 上，直接复用其全量统计结果，
// 不引入额外的 goroutine 和重复扫描，也不在事件/查询热路径上。淘汰时对
// 被选中的 Worker 逐个获取写锁并立即释放，不会长时间阻塞在线读写。

// LRUEvictStats 是一轮 LRU 淘汰检查的结果。
type LRUEvictStats struct {
	// TotalHashes 是检查时刻的全局 hash 块数。
	TotalHashes int
	// EvictedWorkers 是本轮被清空 hash 存储的 Worker 数。
	EvictedWorkers int
	// EvictedHashes 是本轮实际释放的 hash 块数。
	EvictedHashes int
}

// lruCandidate 是参与 LRU 排序的单个 Worker 快照。
type lruCandidate struct {
	model      ModelKey
	worker     WorkerKey
	lastAccess time.Time
}

// EvictLRUWorkers 基于预先采集的统计快照执行一轮全局 LRU 淘汰检查。
//
// stats 通常来自本 tick 的 Cache.Stats()，避免重复全量扫描。maxHashes 是
// 高水位 x，margin 是滞回带 a；maxHashes <= 0 时直接返回，表示功能关闭。
func (c *Cache) EvictLRUWorkers(stats []ModelStats, maxHashes, margin int) LRUEvictStats {
	if maxHashes <= 0 {
		return LRUEvictStats{}
	}
	if margin < 0 {
		margin = 0
	}

	total := 0
	var candidates []lruCandidate
	for _, ms := range stats {
		modelKey := ModelKey{ModelName: ms.ModelName, Role: ms.Role}
		for _, ws := range ms.Workers {
			candidates = append(candidates, lruCandidate{
				model:      modelKey,
				worker:     ws.Worker,
				lastAccess: ws.LastAccess,
			})
		}
		total += ms.TotalHashes
	}
	result := LRUEvictStats{TotalHashes: total}
	if total <= maxHashes {
		return result
	}

	// 最久未访问的排在最前；lastAccess 相同的次序不影响正确性。
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].lastAccess.Before(candidates[j].lastAccess)
	})

	target := maxHashes - margin
	remaining := total
	for _, candidate := range candidates {
		if remaining <= target {
			break
		}
		// 统计快照与淘汰之间存在并发窗口，Worker 可能已被并发清掉，
		// 重新查找并以写锁下的真实块数为准。
		model, ok := c.findModel(candidate.model)
		if !ok {
			continue
		}
		state, ok := model.findWorker(candidate.worker)
		if !ok {
			continue
		}
		cleared := state.evictAll()
		if cleared == 0 {
			continue
		}
		remaining -= cleared
		result.EvictedWorkers++
		result.EvictedHashes += cleared
		// Worker 维度是高基数，不能进 perf tag，只走 slog 供下钻。
		slog.Warn("kv cache LRU evicted worker hashes",
			"model", candidate.model.ModelName, "role", candidate.model.Role,
			"worker", candidate.worker, "cleared_hashes", cleared,
			"last_access", candidate.lastAccess,
			"remaining_hashes", remaining, "target", target)
	}
	return result
}

// evictAll 清空 Worker 的全部 hash 存储，返回实际释放的块数。
//
// 统计与清空之间存在并发窗口，因此以写锁下的真实 len 为准，而不是
// 排序阶段采集到的快照值。
func (s *WorkerState) evictAll() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	cleared := len(s.prefixes)
	clear(s.prefixes)
	return cleared
}

// runLRUEviction 执行一轮淘汰检查并上报指标与日志，挂在 stats tick 上。
func runLRUEviction(ctx context.Context, cache *Cache, stats []ModelStats, maxHashes, margin int) {
	start := time.Now()
	result := cache.EvictLRUWorkers(stats, maxHashes, margin)
	elapsed := time.Since(start)

	perf.Record(perf.MetricCacheLRUEvictedWorkers, result.EvictedWorkers)
	perf.Record(perf.MetricCacheLRUEvictedHashes, result.EvictedHashes)
	perf.Record(perf.MetricCacheLRUCheckCostUS, int(elapsed.Microseconds()))

	// 发生淘汰说明全局块数越过了高水位，值得告警级别的日志。
	level := slog.LevelDebug
	if result.EvictedWorkers > 0 {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, "kv cache LRU eviction check done",
		"max_hashes", maxHashes, "margin", margin,
		"total_hashes", result.TotalHashes,
		"evicted_workers", result.EvictedWorkers,
		"evicted_hashes", result.EvictedHashes,
		"elapsed_ms", elapsed.Milliseconds())
}
