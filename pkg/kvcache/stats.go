package kvcache

import (
	"context"
	"log/slog"
	"sort"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
)

// WorkerStats 是单个 worker 的统计快照。
type WorkerStats struct {
	Worker     WorkerKey
	Prefixes   int
	LastAccess time.Time
}

// ModelStats 是单个 (ModelName, Role) 分片的统计快照。
type ModelStats struct {
	ModelName   string
	Role        ScheduleRole
	WorkerCount int
	TotalHashes int
	Workers     []WorkerStats
}

// Stats 返回整个 Cache 的统计快照，按 ModelName+Role 排序保证输出稳定。
func (c *Cache) Stats() []ModelStats {
	var result []ModelStats
	c.models.Range(func(key, value any) bool {
		modelKey := key.(ModelKey)
		model := value.(*ModelCache)
		model.lifecycleMu.RLock()
		ms := ModelStats{
			ModelName: modelKey.ModelName,
			Role:      modelKey.Role,
		}
		model.workers.Range(func(k, v any) bool {
			worker := k.(WorkerKey)
			state := v.(*WorkerState)
			state.mu.RLock()
			count := len(state.prefixes)
			state.mu.RUnlock()
			ms.Workers = append(ms.Workers, WorkerStats{Worker: worker, Prefixes: count, LastAccess: state.lastAccess()})
			ms.TotalHashes += count
			return true
		})
		model.lifecycleMu.RUnlock()
		ms.WorkerCount = len(ms.Workers)
		// 按 PodIP+RankID 排序，保证每次输出顺序一致。
		sort.Slice(ms.Workers, func(i, j int) bool {
			if ms.Workers[i].Worker.PodIP != ms.Workers[j].Worker.PodIP {
				return ms.Workers[i].Worker.PodIP < ms.Workers[j].Worker.PodIP
			}
			return ms.Workers[i].Worker.RankID < ms.Workers[j].Worker.RankID
		})
		result = append(result, ms)
		return true
	})
	sort.Slice(result, func(i, j int) bool {
		if result[i].ModelName != result[j].ModelName {
			return result[i].ModelName < result[j].ModelName
		}
		return result[i].Role < result[j].Role
	})
	return result
}

// StartStatsLogger 启动一个后台 goroutine，每 interval 打印一次 Cache 统计。
//
// maxHashes > 0 时，同一 tick 会复用刚采集的统计快照执行一轮 Worker 级 LRU
// 淘汰检查（见 lru.go）：全局 hash 块数越过 maxHashes 时按最近最久未访问
// 顺序清空 Worker 的 hash 存储，直到回落到 maxHashes-margin。复用统计快照
// 避免了独立的淘汰 goroutine 和重复的全量扫描。
// 返回的 cancel 函数可用于提前停止；通常随进程生命周期运行，由 ctx 控制退出。
func StartStatsLogger(ctx context.Context, cache *Cache, interval time.Duration, maxHashes, margin int) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats := cache.Stats()
				logCacheStats(stats)
				if maxHashes > 0 {
					runLRUEviction(ctx, cache, stats, maxHashes, margin)
				}
			}
		}
	}()
}

func logCacheStats(stats []ModelStats) {
	totalWorkers := 0
	totalHashes := 0
	for _, ms := range stats {
		totalWorkers += ms.WorkerCount
		totalHashes += ms.TotalHashes
		maxWorkerHashes := 0
		for _, w := range ms.Workers {
			if w.Prefixes > maxWorkerHashes {
				maxWorkerHashes = w.Prefixes
			}
		}
		tags := []perf.Tag{{Key: perf.TagModel, Value: ms.ModelName}, roleTag(ms.Role)}
		perf.Record(perf.MetricCacheModelWorkers, ms.WorkerCount, tags...)
		perf.Record(perf.MetricCacheModelHashes, ms.TotalHashes, tags...)
		perf.Record(perf.MetricCacheWorkerHashesMax, maxWorkerHashes, tags...)
	}
	perf.Record(perf.MetricCacheHashesTotal, totalHashes)
	perf.Record(perf.MetricCacheWorkersTotal, totalWorkers)
	slog.Info("kv cache stats summary",
		"total_models", len(stats),
		"total_workers", totalWorkers,
		"total_hashes", totalHashes,
	)
	for _, ms := range stats {
		slog.Info("kv cache model stats",
			"model", ms.ModelName,
			"role", ms.Role,
			"worker_count", ms.WorkerCount,
			"total_hashes", ms.TotalHashes,
			"workers", ms.Workers,
		)
	}
}

// roleTag 把调度角色转成低基数 tag 值。
func roleTag(role ScheduleRole) perf.Tag {
	switch role {
	case ScheduleRolePD:
		return perf.Tag{Key: perf.TagRole, Value: "pd"}
	case ScheduleRolePrefill:
		return perf.Tag{Key: perf.TagRole, Value: "prefill"}
	default:
		return perf.Tag{Key: perf.TagRole, Value: "unspecified"}
	}
}
