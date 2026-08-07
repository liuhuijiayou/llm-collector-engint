package kvcache

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

func BenchmarkApplyBatchDirect(b *testing.B) {
	for _, hashCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("Hashes_%d", hashCount), func(b *testing.B) {
			cache := NewCache()
			cache.now = func() time.Time { return time.Unix(1, 0) }
			worker := WorkerKey{PodIP: "benchmark-engine", RankID: 0}
			batch := benchmarkStoredBatch(hashCount)
			model := cache.getOrCreateModel(testModelKey)
			state := model.getOrCreateWorker(worker)
			state.mu.Lock()
			if err := cache.applyBatchDirectLocked(worker, batch, state); err != nil {
				b.Fatal(err)
			}
			state.mu.Unlock()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				state.mu.Lock()
				err := cache.applyBatchDirectLocked(worker, batch, state)
				state.mu.Unlock()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(hashCount), "hashes/op")
		})
	}
}

func BenchmarkApplyBatchDirectParallelWorkers(b *testing.B) {
	for _, hashCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("Hashes_%d", hashCount), func(b *testing.B) {
			cache := NewCache()
			cache.now = func() time.Time { return time.Unix(1, 0) }
			model := cache.getOrCreateModel(testModelKey)
			var workerSequence atomic.Int64

			b.ReportAllocs()
			b.RunParallel(func(parallel *testing.PB) {
				index := workerSequence.Add(1)
				worker := WorkerKey{PodIP: fmt.Sprintf("benchmark-engine-%d", index), RankID: int(index)}
				state := model.getOrCreateWorker(worker)
				batch := benchmarkStoredBatch(hashCount)
				for hashIndex := range batch.Events[0].Hashes {
					batch.Events[0].Hashes[hashIndex] += index * 1_000_000
				}
				for parallel.Next() {
					state.mu.Lock()
					err := cache.applyBatchDirectLocked(worker, batch, state)
					state.mu.Unlock()
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkApplyBatchDirect2000Workers(b *testing.B) {
	const workerCount = 2000
	cache := NewCache()
	cache.now = func() time.Time { return time.Unix(1, 0) }
	model := cache.getOrCreateModel(testModelKey)
	workers := make([]WorkerKey, workerCount)
	states := make([]*WorkerState, workerCount)
	batches := make([]kvevent.KVEventBatch, workerCount)
	for index := range workerCount {
		workers[index] = WorkerKey{PodIP: fmt.Sprintf("benchmark-engine-%d", index), RankID: index}
		states[index] = model.getOrCreateWorker(workers[index])
		batches[index] = benchmarkStoredBatch(8)
		for hashIndex := range batches[index].Events[0].Hashes {
			batches[index].Events[0].Hashes[hashIndex] += int64(index) * 1_000_000
		}
	}
	var sequence atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(parallel *testing.PB) {
		for parallel.Next() {
			index := int(sequence.Add(1)-1) % workerCount
			state := states[index]
			state.mu.Lock()
			err := cache.applyBatchDirectLocked(workers[index], batches[index], state)
			state.mu.Unlock()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.ReportMetric(workerCount, "workers")
}

func benchmarkStoredBatch(hashCount int) kvevent.KVEventBatch {
	hashes := make([]int64, hashCount)
	for index := range hashCount {
		hashes[index] = int64(index + 1)
	}
	return kvevent.KVEventBatch{Events: []kvevent.KVEvent{{
		Kind: kvevent.KindBlockStored, Hashes: hashes, TokenIDs: []uint32{1}, BlockSize: 16, Medium: "GPU",
	}}}
}
