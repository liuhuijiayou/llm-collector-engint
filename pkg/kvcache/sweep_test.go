package kvcache

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTTL = 24 * time.Hour

// applyStored 是 sweep 测试的写入辅助：按给定时间写入一条 BlockStored。
func applyStored(t *testing.T, cache *Cache, worker WorkerKey, at time.Time, parent *int64, hashes ...int64) {
	t.Helper()
	cache.now = func() time.Time { return at }
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent(hashes, parent, "GPU"))); err != nil {
		t.Fatal(err)
	}
}

func workerPrefixHashes(t *testing.T, cache *Cache, worker WorkerKey) map[PrefixHash]struct{} {
	t.Helper()
	model, ok := cache.findModel(testModelKey)
	if !ok {
		return nil
	}
	state, ok := model.findWorker(worker)
	if !ok {
		return nil
	}
	state.mu.RLock()
	defer state.mu.RUnlock()
	hashes := make(map[PrefixHash]struct{}, len(state.prefixes))
	for hash := range state.prefixes {
		hashes[hash] = struct{}{}
	}
	return hashes
}

func sweepOnce(cache *Cache, at time.Time) []SweepStats {
	cache.now = func() time.Time { return at }
	return cache.SweepExpiredPrefixes(context.Background(), testTTL)
}

// TestSweepProtectsStaleAncestorsOfFreshDescendant 覆盖本机制最核心的正确性要求。
//
// 引擎的 BlockStored 只上报新写入的 block，命中的公共前缀不会刷新 UpdatedAt。
// 因此一个每秒都被命中的 system prompt 前缀，其祖先 UpdatedAt 会永远停在首次
// 写入时刻。逐条判 TTL 会把最热的祖先删掉并留下空洞；mark-sweep 必须靠新鲜
// 后代把整条 parent 链保护下来。
func TestSweepProtectsStaleAncestorsOfFreshDescendant(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)

	// h1→h2→h3 是很久以前写入的公共前缀，之后再也没被刷新过。
	applyStored(t, cache, worker, base, nil, 1, 2, 3)
	// 三天后一个请求命中 h1..h3 并新写 h4：引擎只上报 parent=h3, hashes=[4]。
	fresh := base.Add(72 * time.Hour)
	parent := int64(3)
	applyStored(t, cache, worker, fresh, &parent, 4)

	stats := sweepOnce(cache, fresh)
	if len(stats) != 1 {
		t.Fatalf("stats=%+v, want one shard", stats)
	}
	if stats[0].Evicted != 0 {
		t.Fatalf("evicted=%d, want 0: fresh descendant must protect stale ancestors", stats[0].Evicted)
	}
	if stats[0].Expired != 3 || stats[0].Protected != 3 {
		t.Fatalf("expired=%d protected=%d, want 3/3", stats[0].Expired, stats[0].Protected)
	}
	remaining := workerPrefixHashes(t, cache, worker)
	for _, hash := range []PrefixHash{1, 2, 3, 4} {
		if _, exists := remaining[hash]; !exists {
			t.Fatalf("hash %d was evicted; prefix property is broken", hash)
		}
	}
}

// TestSweepEvictsOrphanSubtree 覆盖动机场景：BlockRemoved 丢失后留下的孤立子树。
func TestSweepEvictsOrphanSubtree(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)

	// 活跃分支 h1→h2 会被持续刷新。
	applyStored(t, cache, worker, base, nil, 1, 2)
	// 孤立分支 h10→h11：它们的 Remove 事件丢失了，之后再无任何事件。
	parent := int64(1)
	applyStored(t, cache, worker, base, &parent, 10, 11)

	// TTL 之后刷新活跃分支，孤立分支保持不动。
	later := base.Add(testTTL + time.Hour)
	applyStored(t, cache, worker, later, nil, 1, 2)

	stats := sweepOnce(cache, later)
	if stats[0].Evicted != 2 {
		t.Fatalf("evicted=%d, want 2 orphan hashes", stats[0].Evicted)
	}
	remaining := workerPrefixHashes(t, cache, worker)
	if len(remaining) != 2 {
		t.Fatalf("remaining=%v, want only the live branch", remaining)
	}
	for _, hash := range []PrefixHash{1, 2} {
		if _, exists := remaining[hash]; !exists {
			t.Fatalf("live hash %d was evicted", hash)
		}
	}
	for _, hash := range []PrefixHash{10, 11} {
		if _, exists := remaining[hash]; exists {
			t.Fatalf("orphan hash %d survived", hash)
		}
	}
}

// TestSweepKeepsEverythingWithinTTL 确认健康状态下一轮扫描不删任何东西。
func TestSweepKeepsEverythingWithinTTL(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, worker, base, nil, 1, 2, 3)

	stats := sweepOnce(cache, base.Add(testTTL-time.Minute))
	if stats[0].Expired != 0 || stats[0].Evicted != 0 {
		t.Fatalf("expired=%d evicted=%d, want 0/0 within TTL", stats[0].Expired, stats[0].Evicted)
	}
	if got := len(workerPrefixHashes(t, cache, worker)); got != 3 {
		t.Fatalf("remaining=%d, want 3", got)
	}
}

// TestSweepRechecksUpdatedAtBeforeDelete 覆盖标记与删除之间被 Store 刷新的窗口：
// 标记阶段判定过期的 prefix，若在删除前被刷新，必须保留。
func TestSweepRechecksUpdatedAtBeforeDelete(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, worker, base, nil, 1)

	model, _ := cache.findModel(testModelKey)
	state, _ := model.findWorker(worker)
	now := base.Add(testTTL + time.Hour)

	candidates, stats := state.markExpiredUnprotected(now, testTTL)
	if len(candidates) != 1 || stats.Expired != 1 {
		t.Fatalf("candidates=%v stats=%+v, want one expired hash", candidates, stats)
	}

	// 模拟标记之后到达的 BlockStored 刷新了该 prefix。
	applyStored(t, cache, worker, now, nil, 1)

	if deleted := state.deleteExpired(candidates, now, testTTL); deleted != 0 {
		t.Fatalf("deleted=%d, want 0: refreshed prefix must survive", deleted)
	}
	if _, exists := workerPrefixHashes(t, cache, worker)[1]; !exists {
		t.Fatal("refreshed prefix was deleted")
	}
}

// TestSweepHandlesBrokenParentChain 确认 parent 链断开（gap 或 Restore 造成
// event.Parent 无对应条目）时不会死循环或误删新鲜节点。
func TestSweepHandlesBrokenParentChain(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	// parent=999 在本 Worker 内不存在：applyStoreLocked 从不为 event.Parent 建条目。
	missing := int64(999)
	applyStored(t, cache, worker, base, &missing, 1)

	stats := sweepOnce(cache, base.Add(time.Minute))
	if stats[0].Evicted != 0 {
		t.Fatalf("evicted=%d, want 0", stats[0].Evicted)
	}
	// 同一条链在过期后应被正常回收。
	stats = sweepOnce(cache, base.Add(testTTL+time.Hour))
	if stats[0].Evicted != 1 {
		t.Fatalf("evicted=%d, want 1", stats[0].Evicted)
	}
}

// TestSweepIsolatesWorkers 确认不同 Worker 的同一 PrefixHash 独立计时。
func TestSweepIsolatesWorkers(t *testing.T) {
	cache := NewCache()
	stale := WorkerKey{PodIP: "engine-stale", RankID: 0}
	live := WorkerKey{PodIP: "engine-live", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, stale, base, nil, 1)

	later := base.Add(testTTL + time.Hour)
	applyStored(t, cache, live, later, nil, 1)

	stats := sweepOnce(cache, later)
	if stats[0].Evicted != 1 {
		t.Fatalf("evicted=%d, want 1 (only the stale worker)", stats[0].Evicted)
	}
	if got := len(workerPrefixHashes(t, cache, stale)); got != 0 {
		t.Fatalf("stale worker retains %d prefixes", got)
	}
	if _, exists := workerPrefixHashes(t, cache, live)[1]; !exists {
		t.Fatal("live worker lost its prefix")
	}
}

// TestSweepDeletesAcrossBatches 覆盖超过 sweepDeleteBatch 的删除分页。
func TestSweepDeletesAcrossBatches(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	const total = sweepDeleteBatch*2 + 7
	// 每条都是独立根，互不构成 parent 链，因此全部会过期。
	for index := range total {
		applyStored(t, cache, worker, base, nil, int64(index+1))
	}

	stats := sweepOnce(cache, base.Add(testTTL+time.Hour))
	if stats[0].Evicted != total {
		t.Fatalf("evicted=%d, want %d", stats[0].Evicted, total)
	}
	if got := len(workerPrefixHashes(t, cache, worker)); got != 0 {
		t.Fatalf("remaining=%d, want 0", got)
	}
}

// TestSweepDisabledForNonPositiveTTL 确认 ttl<=0 时不做任何事。
func TestSweepDisabledForNonPositiveTTL(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, worker, base, nil, 1)

	cache.now = func() time.Time { return base.Add(10 * 365 * 24 * time.Hour) }
	if stats := cache.SweepExpiredPrefixes(context.Background(), 0); stats != nil {
		t.Fatalf("stats=%+v, want nil for non-positive TTL", stats)
	}
	if got := len(workerPrefixHashes(t, cache, worker)); got != 1 {
		t.Fatalf("remaining=%d, want 1", got)
	}
}

// TestSweepStopsOnCanceledContext 确认 ctx 取消后立即返回，不继续扫描。
func TestSweepStopsOnCanceledContext(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	base := time.Unix(1_000_000, 0)
	applyStored(t, cache, worker, base, nil, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cache.now = func() time.Time { return base.Add(testTTL + time.Hour) }
	if stats := cache.SweepExpiredPrefixes(ctx, testTTL); len(stats) != 0 {
		t.Fatalf("stats=%+v, want no shard processed", stats)
	}
	if got := len(workerPrefixHashes(t, cache, worker)); got != 1 {
		t.Fatalf("remaining=%d, want 1: canceled sweep must not delete", got)
	}
}

// TestStartTTLSweeperNoopForInvalidSettings 确认非法配置不会启动 goroutine
// 并且不会 panic。
func TestStartTTLSweeperNoopForInvalidSettings(t *testing.T) {
	cache := NewCache()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartTTLSweeper(ctx, cache, 0, time.Hour)
	StartTTLSweeper(ctx, cache, testTTL, 0)
}

// TestSweepConcurrentWithApplyAndQuery 在 -race 下确认后台清理与在线写入、查询
// 并发安全，且不会误删正在被写入的新鲜前缀。
func TestSweepConcurrentWithApplyAndQuery(t *testing.T) {
	cache := NewCache()
	const workerCount = 8
	const rounds = 50
	base := time.Unix(1_000_000, 0)

	// 所有写入都用「当前时刻」，因此没有任何前缀应当过期。
	var clock atomic.Int64
	clock.Store(base.UnixNano())
	cache.now = func() time.Time { return time.Unix(0, clock.Load()) }

	workers := make([]WorkerKey, workerCount)
	for index := range workers {
		workers[index] = WorkerKey{PodIP: fmt.Sprintf("engine-%d", index), RankID: index}
	}

	var writers sync.WaitGroup
	var helpers sync.WaitGroup
	stop := make(chan struct{})

	// 写入者：持续推进时钟并写入新前缀。
	for _, worker := range workers {
		writers.Add(1)
		go func(worker WorkerKey) {
			defer writers.Done()
			for round := range rounds {
				clock.Add(int64(time.Second))
				hash := int64(round + 1)
				if _, err := cache.ApplyBatch(testModelName, worker,
					batchOf(storedKVEvent([]int64{hash}, nil, "GPU"))); err != nil {
					t.Error(err)
					return
				}
			}
		}(worker)
	}

	// 查询者：并发读，确保 sweep 的写锁不会破坏读路径。
	helpers.Add(1)
	go func() {
		defer helpers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			cache.MatchPrefix(testModelName, []PrefixHash{1, 2, 3})
		}
	}()

	// 清理者：反复扫描。TTL 远大于时钟推进量，因此不应删除任何东西。
	helpers.Add(1)
	go func() {
		defer helpers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, stats := range cache.SweepExpiredPrefixes(context.Background(), testTTL) {
				if stats.Evicted != 0 {
					t.Errorf("evicted=%d during concurrent writes, want 0", stats.Evicted)
					return
				}
			}
		}
	}()

	// 写入完成后再停掉查询与清理，保证清理至少与写入完整重叠一次。
	writers.Wait()
	close(stop)
	helpers.Wait()

	for _, worker := range workers {
		if got := len(workerPrefixHashes(t, cache, worker)); got != rounds {
			t.Fatalf("worker %+v has %d prefixes, want %d", worker, got, rounds)
		}
	}
}
