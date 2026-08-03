package kvcache

import (
	"fmt"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

func BenchmarkApplyBatch(b *testing.B) {
	for _, hashCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("Hashes_%d", hashCount), func(b *testing.B) {
			cache := NewCache()
			cache.now = func() time.Time { return time.Unix(1, 0) }
			worker := WorkerKey{InstanceName: "benchmark-engine", AttnDPRank: 0}
			batch := benchmarkStoredBatch(hashCount)
			if _, err := cache.ApplyBatch(testModelName, worker, batch); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := cache.ApplyBatch(testModelName, worker, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(hashCount), "hashes/op")
		})
	}
}

func BenchmarkStageBatch(b *testing.B) {
	for _, hashCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("Hashes_%d", hashCount), func(b *testing.B) {
			cache := NewCache()
			cache.now = func() time.Time { return time.Unix(1, 0) }
			worker := WorkerKey{InstanceName: "benchmark-engine", AttnDPRank: 0}
			batch := benchmarkStoredBatch(hashCount)
			if _, err := cache.ApplyBatch(testModelName, worker, batch); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := cache.StageBatch(testModelName, worker, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(hashCount), "hashes/op")
		})
	}
}

func BenchmarkMatchPrefix(b *testing.B) {
	for _, nodeCount := range []int{1_000, 100_000} {
		cache, hashes := benchmarkCache(b, nodeCount)
		for _, prefixLength := range []int{8, 128} {
			if prefixLength > len(hashes) {
				continue
			}
			query := hashes[:prefixLength]
			b.Run(fmt.Sprintf("Nodes_%d/Prefix_%d/Hit", nodeCount, prefixLength), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					result := cache.MatchPrefix(testModelName, query)
					if len(result.Matches) != 1 || result.Matches[0].MatchedBlocks != prefixLength {
						b.Fatal("unexpected prefix match")
					}
				}
			})
		}

		miss := []PrefixHash{PrefixHash(nodeCount + 1)}
		b.Run(fmt.Sprintf("Nodes_%d/Miss", nodeCount), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if result := cache.MatchPrefix(testModelName, miss); len(result.Matches) != 0 {
					b.Fatal("unexpected prefix match")
				}
			}
		})
	}
}

func BenchmarkMatchPrefixParallel(b *testing.B) {
	cache, hashes := benchmarkCache(b, 100_000)
	query := hashes[:128]
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			result := cache.MatchPrefix(testModelName, query)
			if len(result.Matches) != 1 || result.Matches[0].MatchedBlocks != len(query) {
				b.Error("unexpected prefix match")
				return
			}
		}
	})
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

func benchmarkCache(b *testing.B, nodeCount int) (*Cache, []PrefixHash) {
	b.Helper()
	worker := WorkerKey{InstanceName: "benchmark-engine", AttnDPRank: 0}
	placementKey := PlacementKey{Worker: worker, Medium: "GPU"}
	nodes := make(map[PrefixHash]*PrefixNode, nodeCount)
	workerHashes := map[WorkerKey]map[PrefixHash]struct{}{worker: make(map[PrefixHash]struct{}, nodeCount)}
	hashes := make([]PrefixHash, nodeCount)
	for index := range nodeCount {
		hash := PrefixHash(index + 1)
		hashes[index] = hash
		var parent *PrefixHash
		if index > 0 {
			value := PrefixHash(index)
			parent = &value
		}
		nodes[hash] = &PrefixNode{
			Hash:       hash,
			ParentHash: parent,
			Placements: map[PlacementKey]Placement{
				placementKey: {Key: placementKey, UpdatedAt: time.Unix(1, 0)},
			},
		}
		workerHashes[worker][hash] = struct{}{}
	}
	cache := NewCache()
	if err := cache.Restore(testModelName, nodes, workerHashes); err != nil {
		b.Fatal(err)
	}
	return cache, hashes
}
