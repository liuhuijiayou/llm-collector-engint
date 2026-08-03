package kvcache

import (
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

func TestCacheStoreBuildsChainAndIsIdempotent(t *testing.T) {
	cache := NewCache()
	fixedTime := time.Unix(100, 0)
	cache.now = func() time.Time { return fixedTime }
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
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

func TestCacheStoreSupportsMultipleWorkersAndMedia(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerB := WorkerKey{InstanceName: "engine-b", AttnDPRank: 1}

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
	workerA := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerB := WorkerKey{InstanceName: "engine-b", AttnDPRank: 0}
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
	rank0 := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	rank1 := WorkerKey{InstanceName: "engine-a", AttnDPRank: 1}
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

func TestCacheParentConflictRejectsWholeBatch(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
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
