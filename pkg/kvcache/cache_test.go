package kvcache

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

func TestCacheAppliesDifferentWorkersConcurrently(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{PodIP: "engine-a", RankID: 0}
	workerB := WorkerKey{PodIP: "engine-b", RankID: 1}
	hashA := PrefixHash(101)
	hashB := PrefixHash(102)

	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	cache.now = func() time.Time {
		entered <- struct{}{}
		<-release
		return time.Unix(1, 0)
	}

	errors := make(chan error, 2)
	apply := func(worker WorkerKey, hash PrefixHash) {
		_, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{int64(hash)}, nil, "GPU")))
		errors <- err
	}
	go apply(workerA, hashA)
	go apply(workerB, hashB)

	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			t.Fatal("different worker writes did not execute concurrently")
		}
	}
	close(release)
	for range 2 {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
	}
}

func TestCacheConcurrentWorkersStoreAndClearPrivatePrefixes(t *testing.T) {
	cache := NewCache()
	const workerCount = 32
	workers := make([]WorkerKey, workerCount)
	storeErrors := make(chan error, workerCount)
	for index := range workers {
		workers[index] = WorkerKey{PodIP: fmt.Sprintf("engine-%d", index), RankID: index}
		go func(worker WorkerKey) {
			_, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU")))
			storeErrors <- err
		}(workers[index])
	}
	for range workers {
		if err := <-storeErrors; err != nil {
			t.Fatal(err)
		}
	}
	if placements := len(testModelState(cache).nodes[101].Placements); placements != workerCount {
		t.Fatalf("shared node placements=%d, want %d", placements, workerCount)
	}

	clearErrors := make(chan error, workerCount)
	for _, worker := range workers {
		go func(worker WorkerKey) {
			_, err := cache.ClearRank(testModelName, worker)
			clearErrors <- err
		}(worker)
	}
	for range workers {
		if err := <-clearErrors; err != nil {
			t.Fatal(err)
		}
	}
	nodes, workerHashes := cache.Snapshot(testModelName)
	if len(nodes) != 0 || len(workerHashes) != 0 {
		t.Fatalf("cache after concurrent clears: nodes=%d workers=%d", len(nodes), len(workerHashes))
	}
	model, _ := cache.findModel(testModelKey)
	model.workers.Range(func(workerKey, value any) bool {
		state := value.(*WorkerState)
		state.mu.RLock()
		remaining := len(state.prefixes)
		state.mu.RUnlock()
		if remaining != 0 {
			t.Fatalf("worker %+v retains %d prefixes", workerKey, remaining)
		}
		return true
	})
}

func TestCacheStoreBuildsChainAndIsIdempotent(t *testing.T) {
	cache := NewCache()
	fixedTime := time.Unix(100, 0)
	cache.now = func() time.Time { return fixedTime }
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	parent := int64(100)
	batch := batchOf(storedKVEvent([]int64{101, 102, 103}, &parent, "GPU"))

	if _, err := cache.ApplyBatch(testModelName, worker, batch); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, worker, batch); err != nil {
		t.Fatalf("idempotent store failed: %v", err)
	}

	assertNode(t, cache, 101, prefixPtr(100), 1)
	assertNode(t, cache, 102, prefixPtr(101), 1)
	assertNode(t, cache, 103, prefixPtr(102), 1)
	if got := len(testModelState(cache).workerHashes[worker]); got != 3 {
		t.Fatalf("worker hash count=%d, want 3", got)
	}
}

func TestCacheStoreRefreshesPrefixTTLForAllMedia(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	first := time.Unix(100, 0)
	second := time.Unix(200, 0)
	cache.now = func() time.Time { return first }
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	cache.now = func() time.Time { return second }
	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "CPU")))
	if err != nil {
		t.Fatal(err)
	}
	model, _ := cache.findModel(testModelKey)
	state, _ := model.findWorker(worker)
	state.mu.RLock()
	prefix := cloneWorkerPrefix(state.prefixes[101])
	state.mu.RUnlock()
	if !prefix.UpdatedAt.Equal(second) || len(prefix.Media) != 2 {
		t.Fatalf("prefix updated_at=%v media=%v", prefix.UpdatedAt, prefix.Media)
	}
	if len(delta.Puts) != 2 {
		t.Fatalf("puts=%+v, want refreshed GPU and new CPU", delta.Puts)
	}
	for _, put := range delta.Puts {
		if !put.UpdatedAt.Equal(second) {
			t.Fatalf("put %+v did not use prefix refresh time %v", put, second)
		}
	}
}

func TestCacheStoreSupportsMultipleWorkersAndMedia(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{PodIP: "engine-a", RankID: 0}
	workerB := WorkerKey{PodIP: "engine-b", RankID: 1}

	for _, tc := range []struct {
		worker WorkerKey
		medium string
	}{
		{workerA, "GPU"},
		{workerA, "CPU"},
		{workerB, "GPU"},
	} {
		if _, err := cache.ApplyBatch(testModelName, tc.worker, batchOf(storedKVEvent([]int64{101}, nil, tc.medium))); err != nil {
			t.Fatal(err)
		}
	}

	if got := len(testModelState(cache).nodes[101].Placements); got != 3 {
		t.Fatalf("placement count=%d, want 3", got)
	}
}

func TestCacheRemoveDeletesAllWorkerMediaOnly(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{PodIP: "engine-a", RankID: 0}
	workerB := WorkerKey{PodIP: "engine-b", RankID: 0}
	for _, medium := range []string{"GPU", "CPU"} {
		if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(storedKVEvent([]int64{101}, nil, medium))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cache.ApplyBatch(testModelName, workerB, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(removedKVEvent(101))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(removedKVEvent(101))); err != nil {
		t.Fatalf("idempotent remove failed: %v", err)
	}

	node := testModelState(cache).nodes[101]
	if node == nil || len(node.Placements) != 1 {
		t.Fatalf("node after remove=%+v, want only worker-b placement", node)
	}
	for key := range node.Placements {
		if key.Worker != workerB {
			t.Fatalf("remaining placement worker=%+v, want %+v", key.Worker, workerB)
		}
	}
	if _, exists := testModelState(cache).workerHashes[workerA]; exists {
		t.Fatal("worker-a reverse index still exists")
	}
}

func TestCacheClearRankDoesNotAffectOtherRanks(t *testing.T) {
	cache := NewCache()
	rank0 := WorkerKey{PodIP: "engine-a", RankID: 0}
	rank1 := WorkerKey{PodIP: "engine-a", RankID: 1}
	for _, worker := range []WorkerKey{rank0, rank1} {
		if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := cache.ClearRank(testModelName, rank0); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ClearRank(testModelName, rank0); err != nil {
		t.Fatalf("idempotent clear failed: %v", err)
	}
	if _, exists := testModelState(cache).workerHashes[rank0]; exists {
		t.Fatal("rank0 reverse index still exists")
	}
	for hash, node := range testModelState(cache).nodes {
		for key := range node.Placements {
			if key.Worker == rank0 {
				t.Fatalf("hash %d still contains rank0", hash)
			}
		}
	}
	if got := len(testModelState(cache).workerHashes[rank1]); got != 2 {
		t.Fatalf("rank1 hash count=%d, want 2", got)
	}
}

func TestCacheDifferentWorkersAllowDifferentParentsForSameHash(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{PodIP: "engine-a", RankID: 0}
	workerB := WorkerKey{PodIP: "engine-b", RankID: 0}
	parentA := int64(100)
	parentB := int64(999)
	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(storedKVEvent([]int64{101}, &parentA, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, workerB, batchOf(storedKVEvent([]int64{101}, &parentB, "GPU"))); err != nil {
		t.Fatalf("different worker parent rejected: %v", err)
	}
	model, _ := cache.findModel(testModelKey)
	stateA, _ := model.findWorker(workerA)
	stateB, _ := model.findWorker(workerB)
	stateA.mu.RLock()
	gotA := clonePrefixHash(stateA.prefixes[101].ParentHash)
	stateA.mu.RUnlock()
	stateB.mu.RLock()
	gotB := clonePrefixHash(stateB.prefixes[101].ParentHash)
	stateB.mu.RUnlock()
	if !sameParent(gotA, prefixPtr(100)) || !sameParent(gotB, prefixPtr(999)) {
		t.Fatalf("worker parents = %s, %s", formatParent(gotA), formatParent(gotB))
	}
}

func TestCacheParentConflictRejectsWholeBatch(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	parent100 := int64(100)
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, &parent100, "GPU"))); err != nil {
		t.Fatal(err)
	}

	parent999 := int64(999)
	_, err := cache.ApplyBatch(testModelName, worker, batchOf(
		storedKVEvent([]int64{200}, nil, "GPU"),
		storedKVEvent([]int64{101}, &parent999, "GPU"),
	))
	if !errors.Is(err, ErrParentConflict) {
		t.Fatalf("error=%v, want ErrParentConflict", err)
	}
	if testModelState(cache).nodes[200] != nil {
		t.Fatal("batch was partially applied before parent conflict")
	}
	assertNode(t, cache, 101, prefixPtr(100), 1)
}

func batchOf(events ...kvevent.KVEvent) kvevent.KVEventBatch {
	return kvevent.KVEventBatch{Events: events}
}

func storedKVEvent(hashes []int64, parent *int64, medium string) kvevent.KVEvent {
	return kvevent.KVEvent{
		Kind:      kvevent.KindBlockStored,
		Hashes:    hashes,
		Parent:    parent,
		TokenIDs:  []uint32{1},
		BlockSize: 16,
		Medium:    medium,
	}
}

func removedKVEvent(hashes ...int64) kvevent.KVEvent {
	return kvevent.KVEvent{Kind: kvevent.KindBlockRemoved, Hashes: hashes, Medium: "ignored"}
}

func assertNode(t *testing.T, cache *Cache, hash PrefixHash, parent *PrefixHash, placements int) {
	t.Helper()
	node := testModelState(cache).nodes[hash]
	if node == nil {
		t.Fatalf("node %d missing", hash)
	}
	if !sameParent(node.ParentHash, parent) {
		t.Fatalf("node %d parent=%s, want %s", hash, formatParent(node.ParentHash), formatParent(parent))
	}
	if len(node.Placements) != placements {
		t.Fatalf("node %d placements=%d, want %d", hash, len(node.Placements), placements)
	}
}

func prefixPtr(value PrefixHash) *PrefixHash { return &value }
