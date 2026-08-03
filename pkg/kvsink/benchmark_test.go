package kvsink

import (
	"fmt"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v7"
)

func BenchmarkFlush(b *testing.B) {
	for _, putCount := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("Puts_%d", putCount), func(b *testing.B) {
			server := miniredis.RunT(b)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			b.Cleanup(func() { _ = client.Close() })
			sink, err := New(client, Config{
				Prefix: "benchmark-", Shards: 8, MaxRetry: 1, RetryBackoff: time.Microsecond,
			}, NewMetrics())
			if err != nil {
				b.Fatal(err)
			}
			delta := benchmarkDelta(putCount)
			if err := sink.Flush(delta); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := sink.Flush(delta); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(putCount), "puts/op")
		})
	}
}

func benchmarkDelta(putCount int) kvcache.StagedDelta {
	puts := make([]kvcache.PlacementPut, putCount)
	for index := range putCount {
		var parent *kvcache.PrefixHash
		if index > 0 {
			value := kvcache.PrefixHash(index)
			parent = &value
		}
		puts[index] = kvcache.PlacementPut{
			Hash: kvcache.PrefixHash(index + 1), ParentHash: parent,
			Medium: "GPU", UpdatedAt: time.Unix(1, 0),
		}
	}
	return kvcache.StagedDelta{
		ModelName: "benchmark-model",
		Worker:    kvcache.WorkerKey{InstanceName: "benchmark-engine", AttnDPRank: 0},
		Puts:      puts, SeqHi: 1, CursorState: "healthy",
	}
}
