package kvcache

import (
	"context"
	"testing"
	"time"
)

// lruCheck 是 LRU 测试的执行辅助：先采集统计快照，再按给定水位执行一轮淘汰。
func lruCheck(cache *Cache, maxHashes, margin int) LRUEvictStats {
	return cache.EvictLRUWorkers(cache.Stats(), maxHashes, margin)
}

func workerPrefixCount(t *testing.T, cache *Cache, worker WorkerKey) int {
	t.Helper()
	return len(workerPrefixHashes(t, cache, worker))
}

// TestLRUEvictionNoopBelowHighWater 确认全局块数不超过高水位 x 时一轮检查
// 不做任何事。
func TestLRUEvictionNoopBelowHighWater(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, worker, base, nil, 1, 2, 3)

	stats := lruCheck(cache, 3, 1)
	if stats.TotalHashes != 3 {
		t.Fatalf("total=%d, want 3", stats.TotalHashes)
	}
	if stats.EvictedWorkers != 0 || stats.EvictedHashes != 0 {
		t.Fatalf("evicted workers=%d hashes=%d, want 0/0 at the high water mark",
			stats.EvictedWorkers, stats.EvictedHashes)
	}
	if got := workerPrefixCount(t, cache, worker); got != 3 {
		t.Fatalf("prefixes=%d, want 3", got)
	}
}

// TestLRUEvictionDisabled 确认 maxHashes 非正时功能关闭。
func TestLRUEvictionDisabled(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	applyStored(t, cache, worker, time.Unix(1_000_000, 0), nil, 1, 2, 3)

	stats := lruCheck(cache, 0, 0)
	if stats != (LRUEvictStats{}) {
		t.Fatalf("stats=%+v, want zero value when disabled", stats)
	}
	if got := workerPrefixCount(t, cache, worker); got != 3 {
		t.Fatalf("prefixes=%d, want 3", got)
	}
}

// TestLRUEvictionEvictsLeastRecentlyUsedUntilTarget 覆盖水位与滞回的核心逻辑：
// 全局块数越过 x 后按 LRU 序清空 Worker，直到块数回落到 x-a 为止。
func TestLRUEvictionEvictsLeastRecentlyUsedUntilTarget(t *testing.T) {
	cache := NewCache()
	base := time.Unix(1_000_000, 0)
	// 三个 Worker 各 10 块，写入时间递增：w1 最久未访问，w3 最新。
	workers := []WorkerKey{
		{PodIP: "engine-a", RankID: 0},
		{PodIP: "engine-b", RankID: 0},
		{PodIP: "engine-c", RankID: 0},
	}
	for i, worker := range workers {
		first := int64(i*100 + 1)
		hashes := make([]int64, 0, 10)
		for h := first; h < first+10; h++ {
			hashes = append(hashes, h)
		}
		applyStored(t, cache, worker, base.Add(time.Duration(i)*time.Hour), nil, hashes...)
	}

	// total=30 > x=25，滞回带 a=10 → 目标 15。清掉 w1(10) 后剩 20 仍超，
	// 再清 w2(10) 后剩 10 ≤ 15，停止。w3 必须完整保留。
	stats := lruCheck(cache, 25, 10)
	if stats.TotalHashes != 30 {
		t.Fatalf("total=%d, want 30", stats.TotalHashes)
	}
	if stats.EvictedWorkers != 2 || stats.EvictedHashes != 20 {
		t.Fatalf("evicted workers=%d hashes=%d, want 2/20", stats.EvictedWorkers, stats.EvictedHashes)
	}
	for _, worker := range workers[:2] {
		if got := workerPrefixCount(t, cache, worker); got != 0 {
			t.Fatalf("worker %+v prefixes=%d, want 0 (evicted)", worker, got)
		}
	}
	if got := workerPrefixCount(t, cache, workers[2]); got != 10 {
		t.Fatalf("hottest worker prefixes=%d, want 10 (untouched)", got)
	}
}

// TestLRUEvictionQueryTouchProtectsWorker 验证「被接口访问」是活跃信号：
// 通过查询接口读到某个 Worker 后，它的 LRU 时间被刷新，淘汰会绕过它去清
// 更久未访问的 Worker。
func TestLRUEvictionQueryTouchProtectsWorker(t *testing.T) {
	cache := NewCache()
	base := time.Unix(1_000_000, 0)
	old := WorkerKey{PodIP: "engine-old", RankID: 0}
	queried := WorkerKey{PodIP: "engine-queried", RankID: 0}
	applyStored(t, cache, old, base, nil, 1, 2)
	applyStored(t, cache, queried, base, nil, 101, 102)

	// 通过查询接口访问：MatchPrefix 会枚举两个 Worker，但只有 queried
	// 命中 hash 101，因此只有它的 lastAccess 被刷新为真实当前时间
	// （远晚于 base）；old 未命中，只是被扫了一眼，不算访问。
	if result := cache.MatchPrefix(testModelName, []PrefixHash{101}); len(result.Matches) != 1 {
		t.Fatalf("MatchPrefix=%+v, want one match", result)
	}

	// total=4 > x=3，a=1 → 目标 2。必须先清最久未访问的 old。
	stats := lruCheck(cache, 3, 1)
	if stats.EvictedWorkers != 1 || stats.EvictedHashes != 2 {
		t.Fatalf("evicted workers=%d hashes=%d, want 1/2", stats.EvictedWorkers, stats.EvictedHashes)
	}
	if got := workerPrefixCount(t, cache, old); got != 0 {
		t.Fatalf("stale worker prefixes=%d, want 0 (evicted)", got)
	}
	if got := workerPrefixCount(t, cache, queried); got != 2 {
		t.Fatalf("queried worker prefixes=%d, want 2 (protected by interface access)", got)
	}
}

// TestQueryTouchOnlyOnHit 确认查询接口只有命中才刷新 lastAccess，
// 未命中的扫描不构成访问。
func TestQueryTouchOnlyOnHit(t *testing.T) {
	cache := NewCache()
	base := time.Unix(1_000_000, 0)
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	applyStored(t, cache, worker, base, nil, 1, 2)

	model, ok := cache.findModel(testModelKey)
	if !ok {
		t.Fatal("model shard missing")
	}
	state, ok := model.findWorker(worker)
	if !ok {
		t.Fatal("worker missing")
	}
	before := state.lastAccess()

	// 未命中：lastAccess 保持写入时刻。
	if result := cache.MatchPrefix(testModelName, []PrefixHash{999}); len(result.Matches) != 0 {
		t.Fatalf("MatchPrefix=%+v, want no match", result)
	}
	if got := state.lastAccess(); !got.Equal(before) {
		t.Fatalf("lastAccess changed to %v on a miss, want unchanged %v", got, before)
	}

	// 命中：lastAccess 被刷新到更晚的时刻。
	if result := cache.MatchPrefix(testModelName, []PrefixHash{1}); len(result.Matches) != 1 {
		t.Fatalf("MatchPrefix=%+v, want one match", result)
	}
	if got := state.lastAccess(); !got.After(before) {
		t.Fatalf("lastAccess=%v, want refreshed past %v on a hit", got, before)
	}
}

// TestLRUEvictionKeepsWorkerEntry 确认淘汰只清空 hash 存储：WorkerState 仍
// 留在索引中，后续事件可以正常重建，与 ClearRank 语义一致。
//
// LRU 活跃信号仅由 RPC 查询 (MatchPrefix 命中) 更新；写入/Clear 路径不刷新
// lastAccess。因此本测试通过 MatchPrefix 命中 hot 的 hash 来保护它，stale
// 因从未被查询而排在淘汰队列最前。
func TestLRUEvictionKeepsWorkerEntry(t *testing.T) {
	cache := NewCache()
	base := time.Unix(1_000_000, 0)
	stale := WorkerKey{PodIP: "engine-stale", RankID: 0}
	hot := WorkerKey{PodIP: "engine-hot", RankID: 0}
	applyStored(t, cache, stale, base, nil, 1, 2)
	applyStored(t, cache, hot, base.Add(time.Hour), nil, 101, 102)

	// 通过查询接口命中 hot：只有它的 lastAccess 被刷新为真实当前时间
	// （远晚于 base）；stale 未命中，只是被扫了一眼，不算访问。
	if result := cache.MatchPrefix(testModelName, []PrefixHash{101}); len(result.Matches) != 1 {
		t.Fatalf("MatchPrefix=%+v, want one match on hot", result)
	}

	// total=4 > x=3，a=1 → 目标 2。清掉 stale(2) 后剩 2 ≤ 2，停止。
	stats := lruCheck(cache, 3, 1)
	if stats.EvictedWorkers != 1 {
		t.Fatalf("evicted workers=%d, want 1", stats.EvictedWorkers)
	}
	model, ok := cache.findModel(testModelKey)
	if !ok {
		t.Fatal("model shard missing after eviction")
	}
	if _, ok := model.findWorker(stale); !ok {
		t.Fatal("evicted worker entry must stay in the index")
	}
	if got := workerPrefixCount(t, cache, stale); got != 0 {
		t.Fatalf("evicted worker prefixes=%d, want 0", got)
	}

	// 同一 Worker 后续到达的事件正常应用，hash 存储随之重建。
	parent := int64(2)
	applyStored(t, cache, stale, base.Add(2*time.Hour), &parent, 3)
	if got := workerPrefixCount(t, cache, stale); got != 1 {
		t.Fatalf("rebuilt prefixes=%d, want 1", got)
	}
}

// TestLRUEvictionNeverAccessedWorkerFirst 确认进程启动以来从未被访问的
// Worker（lastAccess 为零值，例如恢复回填后尚无读写）排在淘汰队列最前。
//
// LRU 活跃信号仅由 RPC 查询 (MatchPrefix 命中) 更新；写入路径不刷新 lastAccess。
// 因此本测试通过 MatchPrefix 命中 active 的 hash 来给它一个非零 lastAccess，
// restored 从未被查询，lastAccess 保持零值，排在淘汰队列最前。
func TestLRUEvictionNeverAccessedWorkerFirst(t *testing.T) {
	cache := NewCache()
	base := time.Unix(1_000_000, 0)
	restored := WorkerKey{PodIP: "engine-restored", RankID: 0}
	active := WorkerKey{PodIP: "engine-active", RankID: 0}

	// 模拟恢复回填：直接向 WorkerState 写入 prefixes，不经过任何读写路径，
	// lastAccess 保持零值。
	model := cache.getOrCreateModel(testModelKey)
	state := model.getOrCreateWorker(restored)
	state.mu.Lock()
	state.prefixes[PrefixHash(1)] = &WorkerPrefix{Media: map[string]struct{}{"GPU": {}}}
	state.prefixes[PrefixHash(2)] = &WorkerPrefix{Media: map[string]struct{}{"GPU": {}}}
	state.mu.Unlock()

	applyStored(t, cache, active, base, nil, 101, 102)

	// 通过查询接口命中 active：它的 lastAccess 被刷新为真实当前时间
	// （远晚于零值）；restored 未命中，lastAccess 保持零值，排在淘汰队列最前。
	if result := cache.MatchPrefix(testModelName, []PrefixHash{101}); len(result.Matches) != 1 {
		t.Fatalf("MatchPrefix=%+v, want one match on active", result)
	}

	// total=4 > x=3，a=1 → 目标 2。零值 lastAccess 的 restored 排在最前，
	// 清掉它(2) 后剩 2 ≤ 2，停止。
	stats := lruCheck(cache, 3, 1)
	if stats.EvictedWorkers != 1 || stats.EvictedHashes != 2 {
		t.Fatalf("evicted workers=%d hashes=%d, want 1/2", stats.EvictedWorkers, stats.EvictedHashes)
	}
	if got := workerPrefixCount(t, cache, restored); got != 0 {
		t.Fatalf("never-accessed worker prefixes=%d, want 0 (evicted first)", got)
	}
	if got := workerPrefixCount(t, cache, active); got != 2 {
		t.Fatalf("active worker prefixes=%d, want 2", got)
	}
}

// TestStartStatsLoggerRunsLRUCheck 确认 LRU 淘汰挂在统计 tick 上：
// maxHashes > 0 时同一个 ticker 会复用统计快照执行淘汰。
func TestStartStatsLoggerRunsLRUCheck(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	applyStored(t, cache, worker, time.Unix(1_000_000, 0), nil, 1, 2, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartStatsLogger(ctx, cache, 10*time.Millisecond, 2, 1)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if workerPrefixCount(t, cache, worker) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("LRU eviction did not run on the stats tick")
}

// TestStartStatsLoggerSkipsLRUWhenDisabled 确认 maxHashes 非正时统计 tick
// 不执行淘汰。
func TestStartStatsLoggerSkipsLRUWhenDisabled(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	applyStored(t, cache, worker, time.Unix(1_000_000, 0), nil, 1, 2, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartStatsLogger(ctx, cache, 10*time.Millisecond, 0, 0)

	time.Sleep(50 * time.Millisecond)
	if got := workerPrefixCount(t, cache, worker); got != 3 {
		t.Fatalf("prefixes=%d, want 3 (eviction disabled)", got)
	}
}
