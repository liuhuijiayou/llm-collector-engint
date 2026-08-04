package kvrecover

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsink"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v7"
)

func BenchmarkLoadSnapshot(b *testing.B) {
	cases := []struct {
		nodes       int
		workers     int
		concurrency int
		depth       int
	}{
		{nodes: 1_000, workers: 10, concurrency: 4, depth: 500},
		{nodes: 10_000, workers: 100, concurrency: 4, depth: 500},
		{nodes: 10_000, workers: 100, concurrency: 1, depth: 100},
		{nodes: 10_000, workers: 100, concurrency: 8, depth: 1_000},
	}
	for _, testCase := range cases {
		name := fmt.Sprintf("Nodes_%d/Workers_%d/Concurrency_%d/Depth_%d",
			testCase.nodes, testCase.workers, testCase.concurrency, testCase.depth)
		b.Run(name, func(b *testing.B) {
			server := miniredis.RunT(b)
			client := redis.NewClient(&redis.Options{Addr: server.Addr()})
			b.Cleanup(func() { _ = client.Close() })
			benchmarkSnapshotData(b, client, testCase.nodes, testCase.workers)

			loader, err := NewLoader(client, Config{
				Prefix: "benchmark-", ScanBatchSize: 500,
				LoadConcurrency: testCase.concurrency, PipelineDepth: testCase.depth, MaxRetry: 1,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				result, err := loader.Load(context.Background())
				if err != nil {
					b.Fatal(err)
				}
				if result.Stats.NodesLoaded != testCase.nodes {
					b.Fatalf("nodes=%d, want %d", result.Stats.NodesLoaded, testCase.nodes)
				}
			}
			b.ReportMetric(float64(testCase.nodes), "nodes/op")
		})
	}
}

func benchmarkSnapshotData(b *testing.B, client *redis.Client, nodeCount, workerCount int) {
	b.Helper()
	const modelName = "benchmark-model"
	keys := kvsink.NewKeys("benchmark-")
	if err := client.SAdd(keys.Models(), modelName).Err(); err != nil {
		b.Fatal(err)
	}
	expiresAt := float64(time.Now().Add(time.Hour).Unix())
	for workerIndex := range workerCount {
		worker := kvcache.WorkerKey{InstanceName: fmt.Sprintf("engine-%04d", workerIndex), AttnDPRank: 0}
		member := fmt.Sprintf("%s|%d", worker.InstanceName, worker.AttnDPRank)
		pipe := client.Pipeline()
		pipe.SAdd(keys.Workers(modelName), member)
		pipe.ZAdd(keys.CursorWorkers(modelName), &redis.Z{Score: expiresAt, Member: member})
		pipe.Set(keys.Cursor(modelName, worker), "healthy|1", time.Hour)
		for hashIndex := workerIndex; hashIndex < nodeCount; hashIndex += workerCount {
			hash := kvcache.PrefixHash(hashIndex + 1)
			pipe.SAdd(keys.Worker(modelName, worker), strconv.FormatInt(int64(hash), 10))
			parent := ""
			if hashIndex > 0 {
				parent = strconv.Itoa(hashIndex)
			}
			pipe.HSet(keys.Node(modelName, hash), kvsink.ParentField(), parent)
			pipe.HSet(keys.Node(modelName, hash), member+"|GPU", "1")
		}
		if _, err := pipe.Exec(); err != nil {
			b.Fatal(err)
		}
	}
}
