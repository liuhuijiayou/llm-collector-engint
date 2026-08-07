package kvcache

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestMatchPrefixReturnsLongestContinuousHits(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	if _, err := cache.ApplyBatch(testModelName, worker,
		batchOf(storedKVEvent([]int64{101, 102, 103}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	// Full match.
	result := cache.MatchPrefix(testModelName, []PrefixHash{101, 102, 103})
	if len(result.Matches) != 1 || result.Matches[0].Worker != worker || result.Matches[0].MatchedBlocks != 3 {
		t.Fatalf("MatchPrefix(101,102,103)=%+v, want 1 match with 3 blocks", result)
	}

	// Partial match: request extends beyond stored prefix.
	result = cache.MatchPrefix(testModelName, []PrefixHash{101, 102, 103, 104})
	if len(result.Matches) != 1 || result.Matches[0].MatchedBlocks != 3 {
		t.Fatalf("MatchPrefix(101..104)=%+v, want 3 blocks", result)
	}

	// No match: first hash missing.
	result = cache.MatchPrefix(testModelName, []PrefixHash{999})
	if len(result.Matches) != 0 {
		t.Fatalf("MatchPrefix(999)=%+v, want empty", result)
	}

	// Empty hashes.
	if result := cache.MatchPrefix(testModelName, nil); len(result.Matches) != 0 {
		t.Fatalf("MatchPrefix(nil)=%+v, want empty", result)
	}
}

func TestMatchPrefixIsolatedByModel(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	if _, err := cache.ApplyBatch("model-a", worker,
		batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if got := cache.MatchPrefix("model-b", []PrefixHash{101, 102}); len(got.Matches) != 0 {
		t.Fatalf("MatchPrefix(model-b)=%+v, want empty", got)
	}
	if got := cache.MatchPrefix("model-a", []PrefixHash{101, 102}); len(got.Matches) != 1 || got.Matches[0].MatchedBlocks != 2 {
		t.Fatalf("MatchPrefix(model-a)=%+v, want 2 blocks", got)
	}
}

// seedModelWithHashes 在指定 role 的模型分片里直接预置一组连续前缀 hash，
// 便于 MatchPrefixByRole 测试跳过 Kafka/cursor 链路快速构造场景。
func seedModelWithHashes(t *testing.T, svc *Service, modelName string, role ScheduleRole, worker WorkerKey, hashes []int64) {
	t.Helper()
	modelKey := ModelKey{ModelName: modelName, Role: role}
	model := svc.cache.getOrCreateModel(modelKey)
	model.lifecycleMu.RLock()
	state := model.getOrCreateWorker(worker)
	state.mu.Lock()
	if err := svc.cache.applyBatchDirectLocked(
		worker, batchOf(storedKVEvent(hashes, nil, "GPU")), state); err != nil {
		t.Fatal(err)
	}
	state.mu.Unlock()
	model.lifecycleMu.RUnlock()
}

func TestMatchPrefixByRoleReturnsPerCandidateHits(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-a", RankID: 0}, []int64{101, 102, 103})

	candidates := []CacheCandidate{
		{PodIP: "engine-a", RankID: 0},
		{PodIP: "engine-b", RankID: 0},
	}
	result, err := svc.MatchPrefixByRole(testModelName, role, []PrefixHash{101, 102, 103, 104}, candidates)
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 2 {
		t.Fatalf("got %d matches, want 2", len(result.Matches))
	}
	if m := result.Matches[0]; m.PodIP != "engine-a" || m.RankID != 0 || m.MatchedBlocks != 3 || m.HitRate != 0.75 {
		t.Errorf("engine-a match=%+v, want 3 blocks / 0.75 hit rate", m)
	}
	if m := result.Matches[1]; m.PodIP != "engine-b" || m.RankID != 0 || m.MatchedBlocks != 0 || m.HitRate != 0 {
		t.Errorf("engine-b match=%+v, want 0 blocks", m)
	}
}

func TestMatchPrefixByRoleReturnsPerRankHits(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-a", RankID: 0}, []int64{101, 102})
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-a", RankID: 1}, []int64{101, 102, 103})

	// 每个 (pod_ip, rank_id) 候选只查自己那个 rank 的命中。
	result, err := svc.MatchPrefixByRole(testModelName, role,
		[]PrefixHash{101, 102, 103},
		[]CacheCandidate{
			{PodIP: "engine-a", RankID: 0},
			{PodIP: "engine-a", RankID: 1},
		})
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 2 {
		t.Fatalf("got %d matches, want 2", len(result.Matches))
	}
	if m := result.Matches[0]; m.PodIP != "engine-a" || m.RankID != 0 || m.MatchedBlocks != 2 {
		t.Errorf("rank 0 match=%+v, want 2 blocks", m)
	}
	if m := result.Matches[1]; m.PodIP != "engine-a" || m.RankID != 1 || m.MatchedBlocks != 3 {
		t.Errorf("rank 1 match=%+v, want 3 blocks", m)
	}
}

func TestMatchPrefixByRoleReturnsErrModelNotFound(t *testing.T) {
	svc := New(nil)
	_, err := svc.MatchPrefixByRole("missing-model", ScheduleRolePD,
		[]PrefixHash{101}, []CacheCandidate{{PodIP: "engine-a", RankID: 0}})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("got err = %v, want ErrModelNotFound", err)
	}
}

func TestMatchPrefixByRoleEmptyHashesReturnsCandidatesUnchanged(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-a", RankID: 0}, []int64{101, 102, 103})

	candidates := []CacheCandidate{{PodIP: "engine-a", RankID: 0}}
	result, err := svc.MatchPrefixByRole(testModelName, role, nil, candidates)
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 1 || result.Matches[0].MatchedBlocks != 0 || result.Matches[0].HitRate != 0 {
		t.Fatalf("got %+v, want 1 match with 0 blocks for empty hashes", result.Matches)
	}
}

// TestMatchPrefixByRoleEmptyCandidatesEnumeratesAllWorkers 验证 candidates 为空时
// 会枚举模型下全部 worker，每个 worker 返回各自的命中情况。
func TestMatchPrefixByRoleEmptyCandidatesEnumeratesAllWorkers(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-a", RankID: 0}, []int64{101, 102, 103})
	seedModelWithHashes(t, svc, testModelName, role,
		WorkerKey{PodIP: "engine-b", RankID: 0}, []int64{101, 102})

	result, err := svc.MatchPrefixByRole(testModelName, role,
		[]PrefixHash{101, 102, 103}, nil)
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 2 {
		t.Fatalf("got %d matches, want 2 (all workers enumerated)", len(result.Matches))
	}
	// sync.Map.Range 顺序不确定，按 (PodIP, RankID) 收集校验。
	got := make(map[WorkerKey]int, len(result.Matches))
	for _, m := range result.Matches {
		got[WorkerKey{PodIP: m.PodIP, RankID: m.RankID}] = m.MatchedBlocks
	}
	if got[WorkerKey{PodIP: "engine-a", RankID: 0}] != 3 {
		t.Errorf("engine-a match = %d, want 3", got[WorkerKey{PodIP: "engine-a", RankID: 0}])
	}
	if got[WorkerKey{PodIP: "engine-b", RankID: 0}] != 2 {
		t.Errorf("engine-b match = %d, want 2", got[WorkerKey{PodIP: "engine-b", RankID: 0}])
	}
}

// TestMatchPrefixByRoleUnspecifiedRoleTraversesPDAndPrefill 验证 role 未指定时
// 同时遍历 PD 与 Prefill 两个角色分片，命中各自 worker。注意 longestPrefixMatch
// 要求查询的 hashes 是从根开始连续的前缀，因此 PD 与 Prefill 各自的查询必须
// 用各自的根哈希序列。
func TestMatchPrefixByRoleUnspecifiedRoleTraversesPDAndPrefill(t *testing.T) {
	svc := New(nil)
	seedModelWithHashes(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-pd", RankID: 0}, []int64{101, 102, 103})
	seedModelWithHashes(t, svc, testModelName, ScheduleRolePrefill,
		WorkerKey{PodIP: "engine-prefill", RankID: 0}, []int64{201, 202, 203})

	// candidates 为空触发全量枚举，role 未指定覆盖两个分片。两个 worker 都会
	// 出现在结果中，但只有 PD worker 能匹配 PD 根前缀，Prefill worker 命中 0。
	pdHashes := []PrefixHash{101, 102, 103, 104}
	result, err := svc.MatchPrefixByRole(testModelName, ScheduleRoleUnspecified, pdHashes, nil)
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 2 {
		t.Fatalf("got %d matches, want 2 (PD + Prefill workers enumerated)", len(result.Matches))
	}
	got := make(map[WorkerKey]int, len(result.Matches))
	for _, m := range result.Matches {
		got[WorkerKey{PodIP: m.PodIP, RankID: m.RankID}] = m.MatchedBlocks
	}
	if got[WorkerKey{PodIP: "engine-pd", RankID: 0}] != 3 {
		t.Errorf("engine-pd match = %d, want 3", got[WorkerKey{PodIP: "engine-pd", RankID: 0}])
	}
	if got[WorkerKey{PodIP: "engine-prefill", RankID: 0}] != 0 {
		t.Errorf("engine-prefill match = %d, want 0 (hash root mismatch)", got[WorkerKey{PodIP: "engine-prefill", RankID: 0}])
	}

	// 再用 Prefill 序列查一次，应只命中 Prefill worker。
	prefillHashes := []PrefixHash{201, 202, 203, 204}
	result, err = svc.MatchPrefixByRole(testModelName, ScheduleRoleUnspecified, prefillHashes, nil)
	if err != nil {
		t.Fatalf("MatchPrefixByRole error = %v", err)
	}
	if len(result.Matches) != 2 {
		t.Fatalf("got %d matches, want 2 (PD + Prefill workers enumerated)", len(result.Matches))
	}
	got = make(map[WorkerKey]int, len(result.Matches))
	for _, m := range result.Matches {
		got[WorkerKey{PodIP: m.PodIP, RankID: m.RankID}] = m.MatchedBlocks
	}
	if got[WorkerKey{PodIP: "engine-pd", RankID: 0}] != 0 {
		t.Errorf("engine-pd match = %d, want 0 (hash root mismatch)", got[WorkerKey{PodIP: "engine-pd", RankID: 0}])
	}
	if got[WorkerKey{PodIP: "engine-prefill", RankID: 0}] != 3 {
		t.Errorf("engine-prefill match = %d, want 3", got[WorkerKey{PodIP: "engine-prefill", RankID: 0}])
	}
}

// TestMatchPrefixByRoleUnspecifiedRoleReturnsErrWhenNeitherExists 验证 role 未指定
// 且两个分片都不存在时返回 ErrModelNotFound。
func TestMatchPrefixByRoleUnspecifiedRoleReturnsErrWhenNeitherExists(t *testing.T) {
	svc := New(nil)
	_, err := svc.MatchPrefixByRole("missing-model", ScheduleRoleUnspecified,
		[]PrefixHash{101}, nil)
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("got err = %v, want ErrModelNotFound", err)
	}
}

// int64ChainRange 返回 [start, end] 闭区间内连续整数构成的 hash 切片，
// 用于快速构造可形成链式 parent 的前缀序列。seedModelWithHashes 把整段切片
// 作为单个 BlockStored 事件写入，自动生成 parent->child 链。
func int64ChainRange(start, end int64) []int64 {
	hashes := make([]int64, 0, end-start+1)
	for h := start; h <= end; h++ {
		hashes = append(hashes, h)
	}
	return hashes
}

// toPrefixHashes 将 int64 切片转换为 []PrefixHash，供 MatchPrefixByRole 查询使用。
func toPrefixHashes(values []int64) []PrefixHash {
	hashes := make([]PrefixHash, 0, len(values))
	for _, v := range values {
		hashes = append(hashes, PrefixHash(v))
	}
	return hashes
}

// toCandidates 把 WorkerKey 切片转成 CacheCandidate 切片，保持顺序。
func toCandidates(workers []WorkerKey) []CacheCandidate {
	candidates := make([]CacheCandidate, 0, len(workers))
	for _, w := range workers {
		candidates = append(candidates, CacheCandidate{PodIP: w.PodIP, RankID: w.RankID})
	}
	return candidates
}

// filterWorkersByPod 返回 workers 中 PodIP 等于 podIP 的子集，保持原顺序。
func filterWorkersByPod(workers []WorkerKey, podIP string) []WorkerKey {
	filtered := make([]WorkerKey, 0, len(workers))
	for _, w := range workers {
		if w.PodIP == podIP {
			filtered = append(filtered, w)
		}
	}
	return filtered
}

// TestMatchPrefixByRoleLargeFanOut 在大规模 worker 与多 prompt 查询场景下验证
// MatchPrefixByRole 的并行二分查找与命中归并行为，覆盖规模与边界：
//   - 至少 5 个 worker：本用例构造 6 个 PD worker（engine-a / engine-b 各 3 个 rank）；
//   - 每个 worker 至少 20 个 hash：每个 worker 预置 25 个连续前缀 hash；
//   - 至少 10 个 prompt 查询：本用例执行 12 个查询，覆盖完整命中、部分命中、
//     查询超出存储长度、根哈希不匹配、空 hashes、空 candidates 全量枚举、
//     candidates 子集等场景，并校验每个 worker 的命中块数与命中率。
func TestMatchPrefixByRoleLargeFanOut(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD

	const perWorkerHashes = 25
	// 6 个 PD worker：engine-a 和 engine-b 上各 3 个 rank。
	workers := []WorkerKey{
		{PodIP: "engine-a", RankID: 0},
		{PodIP: "engine-a", RankID: 1},
		{PodIP: "engine-a", RankID: 2},
		{PodIP: "engine-b", RankID: 0},
		{PodIP: "engine-b", RankID: 1},
		{PodIP: "engine-b", RankID: 2},
	}
	// 断言测试规模满足要求，避免后续调整规模时静默跌破下限。
	if len(workers) < 5 {
		t.Fatalf("test requires at least 5 workers, got %d", len(workers))
	}
	if perWorkerHashes < 20 {
		t.Fatalf("test requires at least 20 hashes per worker, got %d", perWorkerHashes)
	}

	// engine-a 上的 rank 共享根 100..124 的链；engine-b 上的 rank 共享根 200..224 的链。
	// 同一 Pod 内不同 rank 拥有完全相同的存储，便于校验并行二分查找在多 rank 上的归并行为。
	chainA := int64ChainRange(100, 124) // 25 hashes: 100..124
	chainB := int64ChainRange(200, 224) // 25 hashes: 200..224
	for _, worker := range workers {
		chain := chainA
		if worker.PodIP == "engine-b" {
			chain = chainB
		}
		seedModelWithHashes(t, svc, testModelName, role, worker, chain)
	}

	allCandidates := toCandidates(workers)
	engineACandidates := toCandidates(filterWorkersByPod(workers, "engine-a"))
	engineBCandidates := toCandidates(filterWorkersByPod(workers, "engine-b"))

	// wantByChain 构造期望命中表：chainA 上的查询只命中 engine-a 的 worker，
	// engine-b 全部 0；chainB 反之亦然。
	wantByChain := func(chainPod string, matched int) map[WorkerKey]int {
		want := make(map[WorkerKey]int, len(workers))
		for _, w := range workers {
			if w.PodIP == chainPod {
				want[w] = matched
			} else {
				want[w] = 0
			}
		}
		return want
	}
	wantNone := func() map[WorkerKey]int {
		want := make(map[WorkerKey]int, len(workers))
		for _, w := range workers {
			want[w] = 0
		}
		return want
	}
	// wantSubset 构造只含某个 Pod 的期望命中表，用于 candidates 子集查询。
	wantSubset := func(podIP string, matched int) map[WorkerKey]int {
		want := make(map[WorkerKey]int)
		for _, w := range workers {
			if w.PodIP == podIP {
				want[w] = matched
			}
		}
		return want
	}

	type query struct {
		name       string
		hashes     []PrefixHash
		candidates []CacheCandidate
		want       map[WorkerKey]int
		wantLen    int // 期望返回的 matches 数量
	}
	queries := []query{
		// 1. chainA 短前缀 (5 个)：engine-a 全部命中 5，engine-b 命中 0。
		{name: "ChainA_ShortPrefix_5", hashes: toPrefixHashes(int64ChainRange(100, 104)),
			candidates: allCandidates, want: wantByChain("engine-a", 5), wantLen: len(allCandidates)},
		// 2. chainA 中等前缀 (20 个)：engine-a 全部命中 20，engine-b 命中 0。
		{name: "ChainA_MidPrefix_20", hashes: toPrefixHashes(int64ChainRange(100, 119)),
			candidates: allCandidates, want: wantByChain("engine-a", 20), wantLen: len(allCandidates)},
		// 3. chainA 完整命中 (25 个)：engine-a 全部命中 25，engine-b 命中 0。
		{name: "ChainA_FullPrefix_25", hashes: toPrefixHashes(int64ChainRange(100, 124)),
			candidates: allCandidates, want: wantByChain("engine-a", 25), wantLen: len(allCandidates)},
		// 4. chainA 查询超出存储长度 (30 个)：engine-a 命中上限 25，engine-b 命中 0。
		{name: "ChainA_ExtendsBeyond_30", hashes: toPrefixHashes(int64ChainRange(100, 129)),
			candidates: allCandidates, want: wantByChain("engine-a", 25), wantLen: len(allCandidates)},
		// 5. chainB 短前缀 (5 个)：engine-b 全部命中 5，engine-a 命中 0。
		{name: "ChainB_ShortPrefix_5", hashes: toPrefixHashes(int64ChainRange(200, 204)),
			candidates: allCandidates, want: wantByChain("engine-b", 5), wantLen: len(allCandidates)},
		// 6. chainB 中等前缀 (20 个)：engine-b 全部命中 20，engine-a 命中 0。
		{name: "ChainB_MidPrefix_20", hashes: toPrefixHashes(int64ChainRange(200, 219)),
			candidates: allCandidates, want: wantByChain("engine-b", 20), wantLen: len(allCandidates)},
		// 7. chainB 完整命中 (25 个)：engine-b 全部命中 25，engine-a 命中 0。
		{name: "ChainB_FullPrefix_25", hashes: toPrefixHashes(int64ChainRange(200, 224)),
			candidates: allCandidates, want: wantByChain("engine-b", 25), wantLen: len(allCandidates)},
		// 8. 根哈希不匹配 (999..1003)：所有 worker 命中 0，但每个候选仍出现在结果中。
		{name: "RootMismatch_NoMatch", hashes: toPrefixHashes(int64ChainRange(999, 1003)),
			candidates: allCandidates, want: wantNone(), wantLen: len(allCandidates)},
		// 9. 空 hashes：每个候选返回 0 命中，数量与 candidates 一致。
		{name: "EmptyHashes_ReturnsAllCandidatesZero", hashes: nil,
			candidates: allCandidates, want: wantNone(), wantLen: len(allCandidates)},
		// 10. 空 candidates + chainA 中等前缀：枚举全部 6 个 worker，engine-a 命中 20。
		{name: "EmptyCandidates_EnumerateAll_ChainA_20", hashes: toPrefixHashes(int64ChainRange(100, 119)),
			candidates: nil, want: wantByChain("engine-a", 20), wantLen: len(workers)},
		// 11. candidates 子集 (仅 engine-a) + chainA 短前缀 (15)：3 个 match，全部命中 15。
		{name: "Subset_EngineA_ChainA_15", hashes: toPrefixHashes(int64ChainRange(100, 114)),
			candidates: engineACandidates, want: wantSubset("engine-a", 15), wantLen: len(engineACandidates)},
		// 12. candidates 子集 (仅 engine-b) + chainB 短前缀 (15)：3 个 match，全部命中 15。
		{name: "Subset_EngineB_ChainB_15", hashes: toPrefixHashes(int64ChainRange(200, 214)),
			candidates: engineBCandidates, want: wantSubset("engine-b", 15), wantLen: len(engineBCandidates)},
	}
	if len(queries) < 10 {
		t.Fatalf("test requires at least 10 prompt queries, got %d", len(queries))
	}

	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			result, err := svc.MatchPrefixByRole(testModelName, role, q.hashes, q.candidates)
			if err != nil {
				t.Fatalf("MatchPrefixByRole error = %v", err)
			}
			if len(result.Matches) != q.wantLen {
				t.Fatalf("got %d matches, want %d (matches=%+v)", len(result.Matches), q.wantLen, result.Matches)
			}
			// sync.Map.Range 顺序非确定，统一按 (PodIP, RankID) 收集后比较。
			got := make(map[WorkerKey]int, len(result.Matches))
			for _, m := range result.Matches {
				wk := WorkerKey{PodIP: m.PodIP, RankID: m.RankID}
				got[wk] = m.MatchedBlocks
			}
			for wk, wantMatched := range q.want {
				gotMatched, ok := got[wk]
				if !ok {
					t.Errorf("worker %+v missing from result", wk)
					continue
				}
				if gotMatched != wantMatched {
					t.Errorf("worker %+v matched=%d, want %d", wk, gotMatched, wantMatched)
				}
			}
			// 校验命中率：matched/total，total 为查询 hashes 长度。空 hashes 时不校验。
			if len(q.hashes) > 0 {
				total := float64(len(q.hashes))
				for _, m := range result.Matches {
					wantRate := float64(m.MatchedBlocks) / total
					if m.HitRate != wantRate {
						t.Errorf("worker %+v hit_rate=%v, want %v", WorkerKey{PodIP: m.PodIP, RankID: m.RankID}, m.HitRate, wantRate)
					}
				}
			}
		})
	}
}

// TestMatchPrefixByRoleLargeFanOutConcurrentReads 在大规模 worker 场景下并发发起
// MatchPrefixByRole 查询，验证 5 个 goroutine 并行二分查找路径下无数据竞争且
// 结果与串行一致。使用 t.Helper 风格的期望表与 TestMatchPrefixByRoleLargeFanOut
// 保持一致，避免维护两份期望。
func TestMatchPrefixByRoleLargeFanOutConcurrentReads(t *testing.T) {
	svc := New(nil)
	role := ScheduleRolePD
	const perWorkerHashes = 25
	workers := []WorkerKey{
		{PodIP: "engine-a", RankID: 0},
		{PodIP: "engine-a", RankID: 1},
		{PodIP: "engine-a", RankID: 2},
		{PodIP: "engine-b", RankID: 0},
		{PodIP: "engine-b", RankID: 1},
		{PodIP: "engine-b", RankID: 2},
	}
	chainA := int64ChainRange(100, 124)
	chainB := int64ChainRange(200, 224)
	for _, worker := range workers {
		chain := chainA
		if worker.PodIP == "engine-b" {
			chain = chainB
		}
		seedModelWithHashes(t, svc, testModelName, role, worker, chain)
	}
	allCandidates := toCandidates(workers)

	// 12 个不同的 prompt 查询并发发起，每个查询重复多次以增加竞争窗口。
	prompts := [][]PrefixHash{
		toPrefixHashes(int64ChainRange(100, 104)),
		toPrefixHashes(int64ChainRange(100, 119)),
		toPrefixHashes(int64ChainRange(100, 124)),
		toPrefixHashes(int64ChainRange(100, 129)),
		toPrefixHashes(int64ChainRange(200, 204)),
		toPrefixHashes(int64ChainRange(200, 219)),
		toPrefixHashes(int64ChainRange(200, 224)),
		toPrefixHashes(int64ChainRange(999, 1003)),
		toPrefixHashes(int64ChainRange(100, 114)),
		toPrefixHashes(int64ChainRange(200, 214)),
		toPrefixHashes(int64ChainRange(100, 109)),
		toPrefixHashes(int64ChainRange(200, 209)),
	}
	if len(prompts) < 10 {
		t.Fatalf("test requires at least 10 prompt queries, got %d", len(prompts))
	}

	type expectation struct {
		matchedByPod map[string]int // PodIP -> 期望命中块数
	}
	expectations := []expectation{
		{matchedByPod: map[string]int{"engine-a": 5, "engine-b": 0}},
		{matchedByPod: map[string]int{"engine-a": 20, "engine-b": 0}},
		{matchedByPod: map[string]int{"engine-a": 25, "engine-b": 0}},
		{matchedByPod: map[string]int{"engine-a": 25, "engine-b": 0}}, // 超出存储上限 25
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 5}},
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 20}},
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 25}},
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 0}}, // 根哈希不匹配
		{matchedByPod: map[string]int{"engine-a": 15, "engine-b": 0}},
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 15}},
		{matchedByPod: map[string]int{"engine-a": 10, "engine-b": 0}},
		{matchedByPod: map[string]int{"engine-a": 0, "engine-b": 10}},
	}

	const repeatsPerPrompt = 50
	var wg sync.WaitGroup
	errs := make(chan error, len(prompts)*repeatsPerPrompt)
	for i, prompt := range prompts {
		expect := expectations[i]
		for r := 0; r < repeatsPerPrompt; r++ {
			wg.Add(1)
			go func(hashes []PrefixHash, expect expectation) {
				defer wg.Done()
				result, err := svc.MatchPrefixByRole(testModelName, role, hashes, allCandidates)
				if err != nil {
					errs <- fmt.Errorf("MatchPrefixByRole error = %v", err)
					return
				}
				if len(result.Matches) != len(allCandidates) {
					errs <- fmt.Errorf("got %d matches, want %d", len(result.Matches), len(allCandidates))
					return
				}
				for _, m := range result.Matches {
					wantMatched, ok := expect.matchedByPod[m.PodIP]
					if !ok {
						errs <- fmt.Errorf("unexpected pod %q in result", m.PodIP)
						return
					}
					if m.MatchedBlocks != wantMatched {
						errs <- fmt.Errorf("pod %q rank %d matched=%d, want %d", m.PodIP, m.RankID, m.MatchedBlocks, wantMatched)
						return
					}
					wantRate := float64(0)
					if len(hashes) > 0 {
						wantRate = float64(m.MatchedBlocks) / float64(len(hashes))
					}
					if m.HitRate != wantRate {
						errs <- fmt.Errorf("pod %q rank %d hit_rate=%v, want %v", m.PodIP, m.RankID, m.HitRate, wantRate)
						return
					}
				}
			}(prompt, expect)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
