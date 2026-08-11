package kvevent

import (
	"fmt"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func BenchmarkDecodeBatch(b *testing.B) {
	for _, eventCount := range []int{1, 10, 100, 1_000} {
		b.Run(fmt.Sprintf("Events_%d", eventCount), func(b *testing.B) {
			payload := benchmarkBatchPayload(b, eventCount, 8)
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()

			for b.Loop() {
				batch, err := DecodeBatch(payload)
				if err != nil {
					b.Fatal(err)
				}
				if len(batch.Events) != eventCount {
					b.Fatalf("events=%d, want %d", len(batch.Events), eventCount)
				}
			}
		})
	}
}

// BenchmarkDecodeBatch4000EventsOneHash 固定 4000 events × 1 hash/event，
// 对齐线上压测主场景的解码输入规模，便于和 Handle 路径基准同口径对比。
func BenchmarkDecodeBatch4000EventsOneHash(b *testing.B) {
	payload := benchmarkBatchPayload(b, 4000, 1)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()

	for b.Loop() {
		batch, err := DecodeBatch(payload)
		if err != nil {
			b.Fatal(err)
		}
		if len(batch.Events) != 4000 {
			b.Fatalf("events=%d, want 4000", len(batch.Events))
		}
	}
}

func BenchmarkDecodeStoredHashes(b *testing.B) {
	for _, hashCount := range []int{1, 8, 64, 256} {
		b.Run(fmt.Sprintf("Hashes_%d", hashCount), func(b *testing.B) {
			payload := benchmarkBatchPayload(b, 1, hashCount)
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()

			for b.Loop() {
				if _, err := DecodeBatch(payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func benchmarkBatchPayload(b *testing.B, eventCount, hashCount int) []byte {
	b.Helper()
	events := make([]interface{}, eventCount)
	for eventIndex := range eventCount {
		hashes := make([]int64, hashCount)
		for hashIndex := range hashCount {
			hashes[hashIndex] = int64(eventIndex*hashCount + hashIndex + 1)
		}
		events[eventIndex] = []interface{}{
			"BlockStored", hashes, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU",
		}
	}
	payload, err := msgpack.Marshal([]interface{}{1721835000.5, events, 0})
	if err != nil {
		b.Fatal(err)
	}
	return payload
}
