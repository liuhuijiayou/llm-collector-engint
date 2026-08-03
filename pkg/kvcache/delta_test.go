package kvcache

import (
	"testing"
	"time"
)

func TestApplyBatchDeltaRecordsPutsWithResolvedParent(t *testing.T) {
	cache := NewCache()
	fixedTime := time.Unix(100, 0)
	cache.now = func() time.Time { return fixedTime }
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	parent := int64(100)

	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, &parent, "GPU")))
	if err != nil {
		t.Fatal(err)
	}

	if delta.Worker != worker {
		t.Fatalf("delta worker=%+v, want %+v", delta.Worker, worker)
	}
	if delta.Cleared {
		t.Fatal("ApplyBatch must not set Cleared")
	}
	if len(delta.Puts) != 2 {
		t.Fatalf("puts=%d, want 2", len(delta.Puts))
	}
	// 链式 parent：101 的父是 100，102 的父是 101。
	assertPut(t, delta.Puts[0], 101, prefixPtr(100), "GPU", fixedTime)
	assertPut(t, delta.Puts[1], 102, prefixPtr(101), "GPU", fixedTime)
}

func TestApplyBatchDeltaKeepsRootParentNil(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}

	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU")))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Puts) != 1 {
		t.Fatalf("puts=%d, want 1", len(delta.Puts))
	}
	// 根节点必须保持 nil：持久化层要靠它区分「根」与「父恰好是 0」。
	if delta.Puts[0].ParentHash != nil {
		t.Fatalf("root parent=%v, want nil", *delta.Puts[0].ParentHash)
	}
}

// PrefixHash 底层是 int64，0 是合法取值。本用例锁定「父为 0」与「根节点」
// 在 delta 层可区分，避免持久化编码把两者混为一谈。
func TestApplyBatchDeltaDistinguishesZeroParentFromRoot(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	zero := int64(0)

	rootDelta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{0}, nil, "GPU")))
	if err != nil {
		t.Fatal(err)
	}
	if rootDelta.Puts[0].ParentHash != nil {
		t.Fatal("hash 0 as root must keep nil parent")
	}

	childDelta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, &zero, "GPU")))
	if err != nil {
		t.Fatal(err)
	}
	if childDelta.Puts[0].ParentHash == nil || *childDelta.Puts[0].ParentHash != 0 {
		t.Fatalf("child parent=%v, want 0", childDelta.Puts[0].ParentHash)
	}
}

func TestApplyBatchDeltaRecordsDropsWithAllMedia(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	other := WorkerKey{InstanceName: "engine-b", AttnDPRank: 0}
	for _, medium := range []string{"GPU", "CPU"} {
		if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, medium))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cache.ApplyBatch(testModelName, other, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(removedKVEvent(101)))
	if err != nil {
		t.Fatal(err)
	}

	if len(delta.Drops) != 1 {
		t.Fatalf("drops=%d, want 1", len(delta.Drops))
	}
	drop := delta.Drops[0]
	if drop.Hash != 101 {
		t.Fatalf("drop hash=%d, want 101", drop.Hash)
	}
	// Remove 删除该 worker 的全部 medium，两者都必须出现在 delta 中，
	// 否则 Layer E 会漏删 Redis 里的 field。
	if len(drop.Media) != 2 || drop.Media[0] != "CPU" || drop.Media[1] != "GPU" {
		t.Fatalf("drop media=%v, want [CPU GPU]", drop.Media)
	}
	// 另一个 worker 仍持有 placement，节点不应被删除。
	if drop.NodeRemoved {
		t.Fatal("NodeRemoved must be false while another worker holds a placement")
	}
}

func TestApplyBatchDeltaMarksNodeRemovedOnLastPlacement(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(removedKVEvent(101)))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Drops) != 1 || !delta.Drops[0].NodeRemoved {
		t.Fatalf("drops=%+v, want NodeRemoved=true", delta.Drops)
	}
}

// 目标不存在时 Remove 幂等成功，且不应产生任何 Redis 删除命令。
func TestApplyBatchDeltaSkipsMissingRemoveTarget(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}

	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(removedKVEvent(999)))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Drops) != 0 {
		t.Fatalf("drops=%+v, want empty", delta.Drops)
	}
}

func TestClearRankDeltaListsEveryRemovedPlacement(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "CPU"))); err != nil {
		t.Fatal(err)
	}

	delta, err := cache.ClearRank(testModelName, worker)
	if err != nil {
		t.Fatal(err)
	}

	if !delta.Cleared {
		t.Fatal("ClearRank must set Cleared")
	}
	if len(delta.Drops) != 2 {
		t.Fatalf("drops=%d, want 2", len(delta.Drops))
	}
	// Clear 携带精确的 (hash, medium)，Layer E 因此无需 SMEMBERS 回查 Redis。
	byHash := make(map[PrefixHash][]string, len(delta.Drops))
	for _, drop := range delta.Drops {
		byHash[drop.Hash] = drop.Media
		if !drop.NodeRemoved {
			t.Fatalf("hash %d NodeRemoved=false, want true", drop.Hash)
		}
	}
	if got := byHash[101]; len(got) != 2 {
		t.Fatalf("hash 101 media=%v, want two media", got)
	}
	if got := byHash[102]; len(got) != 1 || got[0] != "GPU" {
		t.Fatalf("hash 102 media=%v, want [GPU]", got)
	}
}

func TestClearRankDeltaOnUnknownWorkerIsEmpty(t *testing.T) {
	cache := NewCache()
	delta, err := cache.ClearRank(testModelName, WorkerKey{InstanceName: "ghost", AttnDPRank: 3})
	if err != nil {
		t.Fatal(err)
	}
	if !delta.Cleared {
		t.Fatal("Cleared must be true even when nothing was removed")
	}
	if len(delta.Drops) != 0 || len(delta.Puts) != 0 {
		t.Fatalf("delta=%+v, want no puts and no drops", delta)
	}
}

func TestApplyBatchFailureReturnsZeroDelta(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	parent100 := int64(100)
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, &parent100, "GPU"))); err != nil {
		t.Fatal(err)
	}

	parent999 := int64(999)
	delta, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, &parent999, "GPU")))
	if err == nil {
		t.Fatal("expected parent conflict")
	}
	// 校验失败时不得返回部分 delta，否则 Layer E 会持久化被拒绝的变更。
	if len(delta.Puts) != 0 || len(delta.Drops) != 0 {
		t.Fatalf("delta=%+v, want zero value on error", delta)
	}
}

func TestStageBatchNetDeltaPreservesRemoveThenStore(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	cache.now = func() time.Time { return time.Unix(100, 0) }
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	cache.now = func() time.Time { return time.Unix(200, 0) }
	delta, err := cache.StageBatch(testModelName, worker, batchOf(
		removedKVEvent(101),
		storedKVEvent([]int64{101}, nil, "GPU"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Drops) != 0 {
		t.Fatalf("drops=%+v, want none for final stored state", delta.Drops)
	}
	if len(delta.Puts) != 1 {
		t.Fatalf("puts=%+v, want one final put", delta.Puts)
	}
	assertPut(t, delta.Puts[0], 101, nil, "GPU", time.Unix(200, 0))
	if testModelState(cache).nodes[101].Placements[PlacementKey{Worker: worker, Medium: "GPU"}].UpdatedAt.Unix() != 100 {
		t.Fatal("StageBatch modified the committed cache")
	}
}

func TestStageBatchNetDeltaPreservesStoreThenRemove(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	delta, err := cache.StageBatch(testModelName, worker, batchOf(
		storedKVEvent([]int64{101}, nil, "CPU"),
		removedKVEvent(101),
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Puts) != 0 {
		t.Fatalf("puts=%+v, want none for final removed state", delta.Puts)
	}
	if len(delta.Drops) != 1 || !delta.Drops[0].NodeRemoved {
		t.Fatalf("drops=%+v, want final node removal", delta.Drops)
	}
	if got := delta.Drops[0].Media; len(got) != 1 || got[0] != "GPU" {
		t.Fatalf("dropped media=%v, want only pre-existing GPU", got)
	}
	if testModelState(cache).nodes[101] == nil {
		t.Fatal("StageBatch modified the committed cache")
	}
}

func TestStageBatchNetDeltaReplacesWorkerMedia(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	delta, err := cache.StageBatch(testModelName, worker, batchOf(
		removedKVEvent(101),
		storedKVEvent([]int64{101}, nil, "CPU"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(delta.Drops) != 1 || delta.Drops[0].NodeRemoved || len(delta.Drops[0].Media) != 1 || delta.Drops[0].Media[0] != "GPU" {
		t.Fatalf("drops=%+v, want GPU replacement without node removal", delta.Drops)
	}
	if len(delta.Puts) != 1 || delta.Puts[0].Medium != "CPU" {
		t.Fatalf("puts=%+v, want CPU", delta.Puts)
	}
}

func TestApplyBatchReturnsNetDeltaForMixedEventOrder(t *testing.T) {
	t.Run("remove then store", func(t *testing.T) {
		cache := NewCache()
		worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
		cache.now = func() time.Time { return time.Unix(100, 0) }
		if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
			t.Fatal(err)
		}
		cache.now = func() time.Time { return time.Unix(200, 0) }
		delta, err := cache.ApplyBatch(testModelName, worker, batchOf(
			removedKVEvent(101),
			storedKVEvent([]int64{101}, nil, "GPU"),
		))
		if err != nil {
			t.Fatal(err)
		}
		if len(delta.Drops) != 0 || len(delta.Puts) != 1 {
			t.Fatalf("delta=%+v, want one final put", delta)
		}
	})

	t.Run("store then remove", func(t *testing.T) {
		cache := NewCache()
		worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
		if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
			t.Fatal(err)
		}
		delta, err := cache.ApplyBatch(testModelName, worker, batchOf(
			storedKVEvent([]int64{101}, nil, "CPU"),
			removedKVEvent(101),
		))
		if err != nil {
			t.Fatal(err)
		}
		if len(delta.Puts) != 0 || len(delta.Drops) != 1 || !delta.Drops[0].NodeRemoved {
			t.Fatalf("delta=%+v, want one final node removal", delta)
		}
	})
}

func assertPut(t *testing.T, put PlacementPut, hash PrefixHash, parent *PrefixHash, medium string, updatedAt time.Time) {
	t.Helper()
	if put.Hash != hash {
		t.Fatalf("put hash=%d, want %d", put.Hash, hash)
	}
	if !sameParent(put.ParentHash, parent) {
		t.Fatalf("put %d parent=%s, want %s", hash, formatParent(put.ParentHash), formatParent(parent))
	}
	if put.Medium != medium {
		t.Fatalf("put %d medium=%q, want %q", hash, put.Medium, medium)
	}
	if !put.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("put %d updatedAt=%v, want %v", hash, put.UpdatedAt, updatedAt)
	}
}
