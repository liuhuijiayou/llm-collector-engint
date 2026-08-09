package kvcache

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
)

// WorkerPrefix TTL 兜底回收（mark-sweep）。
//
// # 动机
//
// BlockRemoved 事件可能因 Kafka gap、Actor 重试耗尽或 leader 切换而丢失。丢失一次
// Remove 就会在内存里留下一个永远不会被删除的 PrefixHash，长期运行必然导致内存
// 无界增长。TTL 是这条泄漏路径的唯一兜底。
//
// # 为什么是全量扫描而不是 TTL 链表
//
// TTL 设置得很长（默认 24h），因此每轮真正过期的条目在健康状态下应当为 0。TTL
// 链表的全部价值是把清理成本从 O(N) 降到 O(过期数)，而当过期数≈0 时，它换来的
// 收益是零，代价却是永久污染 applyStoreLocked 这条写热路径。全量扫描每轮 O(N)，
// 按 1 小时摊薄后的 CPU 成本可以忽略，且完全不触碰事件热路径。
//
// # 为什么是 mark-sweep 而不是逐条判 TTL
//
// 引擎的 BlockStored 只上报新写入的 block：一个请求命中 h1..h50、新写 h51..h60 时，
// 事件是 (parent=h50, hashes=[h51..h60])，h1..h50 的 UpdatedAt 不会被刷新。于是一个
// 每秒都被命中、永远不会被引擎淘汰的 system prompt 前缀，其 UpdatedAt 会永远停在
// 首次写入时刻。逐条判 TTL 会系统性地删掉最热的祖先，并在 map 里留下空洞，使
// longestPrefixMatch 的二分查找失效。
//
// 因此这里做一次标准的标记-清除：
//
//	roots = UpdatedAt 在 TTL 内的 prefix
//	边    = ParentHash
//	规则  = 从任一 fresh 节点沿 parent 链向上，所有祖先都保护
//	清除  = 过期 且 未被保护
//
// 这条规则在语义上是正确的，而不只是保守近似：引擎侧 radix tree 中子节点存在蕴含
// 父节点存在，所以「有一个新鲜后代」就是「祖先仍然存活」的证明。结果是 evicted
// 集合只包含真正的孤立子树 —— 恰好就是 Remove 丢失留下的垃圾。
//
// # 与热路径的关系
//
// 本文件不修改任何写路径代码。扫描/标记阶段只持 WorkerState 读锁，删除阶段按
// 小批量获取写锁，并在删除前复核 UpdatedAt。

const (
	// sweepDeleteBatch 是单次写锁内删除的条目上限。控制锁持有时长，避免一个
	// 大 Worker 的清理阻塞该 Worker 上的在线查询。
	sweepDeleteBatch = 256

	// sweepWorkerPause 是处理完一个 Worker 后的让出间隔。TTL 回收对及时性没有
	// 要求，用它把成千上万个 Worker 的扫描摊薄到整个周期里，而不是集中在一瞬间。
	sweepWorkerPause = 5 * time.Millisecond
)

// SweepStats 是一轮 TTL mark-sweep 的结果，按 (ModelName, Role) 聚合。
type SweepStats struct {
	ModelName string
	Role      ScheduleRole
	// Examined 是本轮遍历到的 WorkerPrefix 总数。
	Examined int
	// Expired 是 UpdatedAt 已超过 TTL 的条目数（含随后被祖先保护而留下的）。
	Expired int
	// Protected 是过期但因为存在新鲜后代而被保留的条目数。它反映了「热前缀的
	// UpdatedAt 不会被刷新」这一引擎行为的实际规模。
	Protected int
	// Evicted 是最终真正删除的条目数。健康状态下应为 0。
	Evicted int
}

// SweepExpiredPrefixes 对整个 Cache 执行一轮 TTL mark-sweep，返回按分片聚合的结果。
//
// ttl <= 0 时直接返回，不做任何事。
func (c *Cache) SweepExpiredPrefixes(ctx context.Context, ttl time.Duration) []SweepStats {
	if ttl <= 0 {
		return nil
	}
	now := c.now()
	var result []SweepStats
	c.models.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		modelKey := key.(ModelKey)
		model := value.(*ModelCache)
		stats := SweepStats{ModelName: modelKey.ModelName, Role: modelKey.Role}

		// 只持 lifecycleMu 读锁：与 ExportFullSnapshot 一致，不阻塞在线写入，
		// 只与启动 Restore 互斥。
		model.lifecycleMu.RLock()
		model.workers.Range(func(workerKey, workerValue any) bool {
			if ctx.Err() != nil {
				return false
			}
			state := workerValue.(*WorkerState)
			workerStats := state.sweepExpired(now, ttl)
			stats.Examined += workerStats.Examined
			stats.Expired += workerStats.Expired
			stats.Protected += workerStats.Protected
			stats.Evicted += workerStats.Evicted
			if workerStats.Evicted > 0 {
				// Worker 维度是高基数，不能进 perf tag，只走 slog 供下钻。
				slog.Warn("kv prefix TTL evicted orphan hashes",
					"model", modelKey.ModelName, "role", modelKey.Role,
					"worker", workerKey, "evicted", workerStats.Evicted,
					"expired", workerStats.Expired, "protected", workerStats.Protected,
					"examined", workerStats.Examined, "ttl", ttl)
			}
			pauseBetweenWorkers(ctx)
			return true
		})
		model.lifecycleMu.RUnlock()
		result = append(result, stats)
		return true
	})
	return result
}

// pauseBetweenWorkers 在 Worker 之间让出，可被 ctx 取消打断。
func pauseBetweenWorkers(ctx context.Context) {
	timer := time.NewTimer(sweepWorkerPause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// sweepExpired 对单个 Worker 执行 mark-sweep。
//
// 分两个阶段，中间释放锁：
//
//  1. 读锁下扫描并标记，不修改任何状态；
//  2. 小批量写锁删除，删前复核 UpdatedAt。
//
// 两阶段之间新到达的 BlockStored 可能让某个待删节点重新成为祖先，从而在删除后
// 留下空洞。这个窗口可以接受：applyStoreLocked 从不为 event.Parent 建条目，因此
// 一次 sequence gap 本来就会造成同样的空洞，longestPrefixMatch 注释中的前缀属性
// 今天已经是 best-effort。空洞的后果是二分查找可能高报匹配长度，引擎重算缺失
// 部分，只损失性能，不影响输出正确性。
func (s *WorkerState) sweepExpired(now time.Time, ttl time.Duration) SweepStats {
	expired, stats := s.markExpiredUnprotected(now, ttl)
	if len(expired) == 0 {
		return stats
	}
	stats.Evicted = s.deleteExpired(expired, now, ttl)
	return stats
}

// markExpiredUnprotected 在读锁下返回「过期且没有新鲜后代」的 hash 列表。
func (s *WorkerState) markExpiredUnprotected(now time.Time, ttl time.Duration) ([]PrefixHash, SweepStats) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := SweepStats{Examined: len(s.prefixes)}
	if len(s.prefixes) == 0 {
		return nil, stats
	}

	// 第一遍：收集过期集合。
	expired := make(map[PrefixHash]struct{})
	for hash, prefix := range s.prefixes {
		if now.Sub(prefix.UpdatedAt) > ttl {
			expired[hash] = struct{}{}
		}
	}
	stats.Expired = len(expired)
	if len(expired) == 0 {
		return nil, stats
	}

	// 第二遍：从每个 fresh 节点沿 parent 链向上保护祖先。
	//
	// 从 expired 中删除即代表「已保护」，这同时提供了早停条件：一旦走到的节点
	// 不在 expired 里（本就 fresh，或已被别的分支保护过），其上游必然也已处理
	// 完毕，可以立即停止。因此每条 parent 边最多被走一次，整体仍是 O(N)。
	for _, prefix := range s.prefixes {
		if now.Sub(prefix.UpdatedAt) > ttl {
			continue
		}
		s.protectAncestors(prefix.ParentHash, expired)
	}
	stats.Protected = stats.Expired - len(expired)
	if len(expired) == 0 {
		return nil, stats
	}

	candidates := make([]PrefixHash, 0, len(expired))
	for hash := range expired {
		candidates = append(candidates, hash)
	}
	return candidates, stats
}

// protectAncestors 沿 parent 链向上把祖先从 expired 集合中移除。调用方持读锁。
func (s *WorkerState) protectAncestors(parent *PrefixHash, expired map[PrefixHash]struct{}) {
	for cursor := parent; cursor != nil; {
		if _, stillExpired := expired[*cursor]; !stillExpired {
			// 本就 fresh，或已被其他分支保护。上游必然也已处理完毕。
			return
		}
		delete(expired, *cursor)
		ancestor := s.prefixes[*cursor]
		if ancestor == nil {
			// parent 链在本 Worker 内断开：event.Parent 从不建条目，gap 或
			// Restore 都会造成，属于正常情况。
			return
		}
		cursor = ancestor.ParentHash
	}
}

// deleteExpired 按小批量获取写锁删除，返回实际删除数。
//
// 删除前复核 UpdatedAt：标记与删除之间该 prefix 可能刚被 Store 刷新过。
func (s *WorkerState) deleteExpired(candidates []PrefixHash, now time.Time, ttl time.Duration) int {
	deleted := 0
	for start := 0; start < len(candidates); start += sweepDeleteBatch {
		end := min(start+sweepDeleteBatch, len(candidates))
		s.mu.Lock()
		for _, hash := range candidates[start:end] {
			prefix := s.prefixes[hash]
			if prefix == nil || now.Sub(prefix.UpdatedAt) <= ttl {
				continue
			}
			delete(s.prefixes, hash)
			deleted++
		}
		s.mu.Unlock()
	}
	return deleted
}

// StartTTLSweeper 启动一个后台 goroutine，每 interval 执行一轮 TTL mark-sweep。
//
// ttl 或 interval 非正时不启动。首轮延迟一个带抖动的 interval，避免多副本在
// 同一时刻扫描，也避免启动/恢复刚完成就立刻清理。
func StartTTLSweeper(ctx context.Context, cache *Cache, ttl, interval time.Duration) {
	if ttl <= 0 || interval <= 0 {
		slog.Info("kv prefix TTL sweeper disabled", "ttl", ttl, "interval", interval)
		return
	}
	slog.Info("kv prefix TTL sweeper enabled", "ttl", ttl, "interval", interval)
	go func() {
		// 抖动 [0, interval/10)，打散多副本。
		jitter := time.Duration(rand.Int64N(int64(interval/10) + 1))
		timer := time.NewTimer(interval + jitter)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				runTTLSweep(ctx, cache, ttl)
				timer.Reset(interval)
			}
		}
	}()
}

func runTTLSweep(ctx context.Context, cache *Cache, ttl time.Duration) {
	start := time.Now()
	stats := cache.SweepExpiredPrefixes(ctx, ttl)
	elapsed := time.Since(start)

	totalExamined, totalExpired, totalProtected, totalEvicted := 0, 0, 0, 0
	for _, ms := range stats {
		totalExamined += ms.Examined
		totalExpired += ms.Expired
		totalProtected += ms.Protected
		totalEvicted += ms.Evicted
		tags := []perf.Tag{{Key: perf.TagModel, Value: ms.ModelName}, roleTag(ms.Role)}
		perf.Record(perf.MetricCacheTTLEvicted, ms.Evicted, tags...)
		perf.Record(perf.MetricCacheTTLProtected, ms.Protected, tags...)
	}
	perf.Record(perf.MetricCacheTTLSweepCostUS, int(elapsed.Microseconds()))

	// evicted > 0 说明存在 Remove 丢失导致的泄漏，值得告警级别的日志。
	level := slog.LevelInfo
	if totalEvicted > 0 {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, "kv prefix TTL sweep done",
		"ttl", ttl,
		"models", len(stats),
		"examined", totalExamined,
		"expired", totalExpired,
		"protected", totalProtected,
		"evicted", totalEvicted,
		"elapsed_ms", elapsed.Milliseconds())
}
