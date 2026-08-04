package perf_test

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsink"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v7"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	benchmarkModel    = "benchmark-model"
	benchmarkInstance = "benchmark-engine"
	benchmarkPrefix   = "benchmark-pipeline-"
)

type pipelineScenario struct {
	events         int
	hashesPerEvent int
}

type countingSink struct {
	flushes atomic.Int64
}

func (s *countingSink) Flush(kvcache.StagedDelta) error {
	s.flushes.Add(1)
	return nil
}

type pipelineFixture struct {
	service    *kvcache.Service
	flushCount func() int64
	client     *redis.Client
}

func BenchmarkKVWritePipeline(b *testing.B) {
	scenarios := []pipelineScenario{
		{events: 1, hashesPerEvent: 1},
		{events: 1, hashesPerEvent: 8},
		{events: 1, hashesPerEvent: 64},
		{events: 1, hashesPerEvent: 256},
		{events: 10, hashesPerEvent: 8},
		{events: 100, hashesPerEvent: 1},
		{events: 1_000, hashesPerEvent: 1},
	}

	for _, sinkKind := range []string{"NoopSink", "MiniRedis"} {
		for _, scenario := range scenarios {
			name := fmt.Sprintf("%s/Events_%d/HashesPerEvent_%d", sinkKind, scenario.events, scenario.hashesPerEvent)
			b.Run(name, func(b *testing.B) {
				benchmarkKVWriteScenario(b, sinkKind, scenario)
			})
		}
	}

	b.Run("Duplicate", benchmarkKVWriteDuplicate)
}

func benchmarkKVWriteScenario(b *testing.B, sinkKind string, scenario pipelineScenario) {
	b.StopTimer()
	payload := benchmarkStorePayload(b, scenario.events, scenario.hashesPerEvent)
	fixture := newPipelineFixture(b, sinkKind)
	sequence := initializePipeline(b, fixture.service, payload)
	flushesBefore := fixture.flushCount()
	message := events.KafkaKVEventMessage{
		ModelName: benchmarkModel, InstanceName: benchmarkInstance, Payload: payload,
	}
	totalHashes := scenario.events * scenario.hashesPerEvent
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		message.Sequence = sequence
		result := fixture.service.Handle(message, true)
		if result.Disposition != events.Ack || result.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", result.Disposition, result.Err)
		}
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	b.ReportMetric(float64(scenario.events), "events/op")
	b.ReportMetric(float64(totalHashes), "hashes/op")
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertPipelineState(b, fixture, scenario.hashesPerEvent, sequence)
	if got := fixture.flushCount() - flushesBefore; got != int64(b.N) {
		b.Fatalf("timed flushes=%d, want %d", got, b.N)
	}
}

func benchmarkKVWriteDuplicate(b *testing.B) {
	b.StopTimer()
	const hashesPerEvent = 64
	payload := benchmarkStorePayload(b, 1, hashesPerEvent)
	fixture := newPipelineFixture(b, "NoopSink")
	sequence := initializePipeline(b, fixture.service, payload)
	flushesBefore := fixture.flushCount()
	message := events.KafkaKVEventMessage{
		ModelName: benchmarkModel, InstanceName: benchmarkInstance,
		Sequence: sequence, Payload: payload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		result := fixture.service.Handle(message, true)
		if result.Disposition != events.Ack || result.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", result.Disposition, result.Err)
		}
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertPipelineState(b, fixture, hashesPerEvent, sequence)
	if got := fixture.flushCount() - flushesBefore; got != 0 {
		b.Fatalf("duplicate path flushed %d times, want 0", got)
	}
}

func newPipelineFixture(b *testing.B, sinkKind string) pipelineFixture {
	b.Helper()
	service := kvcache.New(nil)
	switch sinkKind {
	case "NoopSink":
		sink := &countingSink{}
		service.SetSink(sink)
		return pipelineFixture{service: service, flushCount: sink.flushes.Load}
	case "MiniRedis":
		server := miniredis.RunT(b)
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		b.Cleanup(func() { _ = client.Close() })
		metrics := kvsink.NewMetrics()
		sink, err := kvsink.New(client, kvsink.Config{
			Prefix: benchmarkPrefix, Shards: 8, MaxRetry: 1,
			RetryBackoff: time.Microsecond, CursorTTL: time.Hour,
		}, metrics)
		if err != nil {
			b.Fatal(err)
		}
		service.SetSink(sink)
		return pipelineFixture{
			service: service,
			flushCount: func() int64 {
				return metrics.Snapshot().FlushTotal
			},
			client: client,
		}
	default:
		b.Fatalf("unknown sink kind %q", sinkKind)
		return pipelineFixture{}
	}
}

func initializePipeline(b *testing.B, service *kvcache.Service, storePayload []byte) uint64 {
	b.Helper()
	clearPayload, err := msgpack.Marshal([]interface{}{
		float64(1), []interface{}{[]interface{}{"AllBlocksCleared"}}, 0,
	})
	if err != nil {
		b.Fatal(err)
	}
	clear := events.KafkaKVEventMessage{
		ModelName: benchmarkModel, InstanceName: benchmarkInstance,
		Sequence: 1, Payload: clearPayload,
	}
	if result := service.Handle(clear, true); result.Disposition != events.Ack || result.Err != nil {
		b.Fatalf("initialize clear disposition=%v err=%v", result.Disposition, result.Err)
	}
	warmup := events.KafkaKVEventMessage{
		ModelName: benchmarkModel, InstanceName: benchmarkInstance,
		Sequence: 2, Payload: storePayload,
	}
	if result := service.Handle(warmup, true); result.Disposition != events.Ack || result.Err != nil {
		b.Fatalf("initialize store disposition=%v err=%v", result.Disposition, result.Err)
	}
	return 2
}

func benchmarkStorePayload(b *testing.B, eventCount, hashesPerEvent int) []byte {
	b.Helper()
	wireEvents := make([]interface{}, eventCount)
	for eventIndex := range eventCount {
		hashes := make([]int64, hashesPerEvent)
		for hashIndex := range hashesPerEvent {
			hashes[hashIndex] = int64(eventIndex*hashesPerEvent + hashIndex + 1)
		}
		wireEvents[eventIndex] = []interface{}{
			"BlockStored", hashes, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU",
		}
	}
	payload, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return payload
}

func assertPipelineState(b *testing.B, fixture pipelineFixture, hashesPerEvent int, sequence uint64) {
	b.Helper()
	key := cursor.Key{
		ModelName: benchmarkModel, InstanceName: benchmarkInstance, AttnDPRank: 0,
	}
	snapshot := fixture.service.Cursors().Snapshot(key)
	if snapshot.State != cursor.StateHealthy || snapshot.LastSequence != sequence {
		b.Fatalf("cursor=%+v, want healthy|%d", snapshot, sequence)
	}
	hashes := make([]kvcache.PrefixHash, hashesPerEvent)
	for index := range hashesPerEvent {
		hashes[index] = kvcache.PrefixHash(index + 1)
	}
	result := fixture.service.MatchPrefix(benchmarkModel, hashes)
	if len(result.Matches) != 1 || result.Matches[0].MatchedBlocks != hashesPerEvent {
		b.Fatalf("matches=%+v, want one %d-block match", result.Matches, hashesPerEvent)
	}
	if fixture.client == nil {
		return
	}
	keys := kvsink.NewKeys(benchmarkPrefix)
	worker := kvcache.WorkerKey{InstanceName: benchmarkInstance, AttnDPRank: 0}
	value, err := fixture.client.Get(keys.Cursor(benchmarkModel, worker)).Result()
	if err != nil {
		b.Fatal(err)
	}
	want := "healthy|" + strconv.FormatUint(sequence, 10)
	if value != want {
		b.Fatalf("redis cursor=%q, want %q", value, want)
	}
}
