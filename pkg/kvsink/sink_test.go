package kvsink

import (
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v7"
)

const testPrefix = "test-"

// newTestSink 启动一个内存 Redis 并返回连上它的 Sink。
//
// miniredis 完整支持本方案用到的 Hash / Set / pipeline 命令——这正是选择
// 原生 Hash 而非 RedisJSON 的主要收益：整个 Layer E 可以离线单测。
func newTestSink(t *testing.T) (*Sink, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	sink, err := New(client, Config{Prefix: testPrefix, Shards: 4, RetryBackoff: time.Millisecond}, NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	return sink, server
}

func testWorker() kvcache.WorkerKey {
	return kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
}

func TestFlushWritesNodeWorkerAndRegistry(t *testing.T) {
	sink, server := newTestSink(t)
	worker := testWorker()
	parent := kvcache.PrefixHash(100)

	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Puts: []kvcache.PlacementPut{
			{Hash: 101, ParentHash: &parent, Medium: "GPU", UpdatedAt: time.Unix(1700000000, 0)},
		},
		SeqHi:       42,
		CursorState: "healthy",
	}
	if err := sink.Flush(delta); err != nil {
		t.Fatal(err)
	}

	if got := server.HGet(testPrefix+testModelNamespace+"node:101", parentField); got != "100" {
		t.Fatalf("__parent=%q, want 100", got)
	}
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", "engine-1|0|GPU"); got != "1700000000" {
		t.Fatalf("placement=%q, want 1700000000", got)
	}
	assertSetMembers(t, server, testPrefix+testModelNamespace+"worker:engine-1:0", "101")
	assertSetMembers(t, server, testPrefix+testModelNamespace+"workers", "engine-1|0")
	if got, err := server.Get(testPrefix + testModelNamespace + "cursor:engine-1:0"); err != nil || got != "healthy|42" {
		t.Fatalf("cursor=%q err=%v, want healthy|42", got, err)
	}
}

func TestFlushRootNodeStoresEmptyParent(t *testing.T) {
	sink, server := newTestSink(t)

	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: testWorker(),
		Puts:   []kvcache.PlacementPut{{Hash: 101, ParentHash: nil, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}
	if err := sink.Flush(delta); err != nil {
		t.Fatal(err)
	}

	// 根节点存空串，使恢复时可与「父 hash 为 0」区分。
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", parentField); got != "" {
		t.Fatalf("root __parent=%q, want empty string", got)
	}
}

func TestFlushIsIdempotent(t *testing.T) {
	sink, server := newTestSink(t)
	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: testWorker(),
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}

	for range 3 {
		if err := sink.Flush(delta); err != nil {
			t.Fatal(err)
		}
	}

	// 重复 flush 不得产生重复 field 或重复 Set 成员。
	fields, err := server.HKeys(testPrefix + testModelNamespace + "node:101")
	if err != nil {
		t.Fatal(err)
	}
	if len(fields) != 2 {
		t.Fatalf("node fields=%v, want 2 (__parent + one placement)", fields)
	}
	assertSetMembers(t, server, testPrefix+testModelNamespace+"worker:engine-1:0", "101")
	assertSetMembers(t, server, testPrefix+testModelNamespace+"workers", "engine-1|0")
}

func TestFlushDropRemovesFieldAndReverseIndex(t *testing.T) {
	sink, server := newTestSink(t)
	worker := testWorker()
	put := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Puts: []kvcache.PlacementPut{
			{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)},
			{Hash: 101, Medium: "CPU", UpdatedAt: time.Unix(2, 0)},
		},
	}
	if err := sink.Flush(put); err != nil {
		t.Fatal(err)
	}

	drop := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Drops:  []kvcache.PlacementDrop{{Hash: 101, Media: []string{"CPU", "GPU"}, NodeRemoved: true}},
	}
	if err := sink.Flush(drop); err != nil {
		t.Fatal(err)
	}

	if server.Exists(testPrefix + testModelNamespace + "node:101") {
		t.Fatal("node key must be deleted once no placement remains")
	}
	if server.Exists(testPrefix + testModelNamespace + "worker:engine-1:0") {
		t.Fatal("empty worker set must not linger")
	}
}

func TestFlushDropKeepsNodeWhenOtherWorkerRemains(t *testing.T) {
	sink, server := newTestSink(t)
	workerA := testWorker()
	workerB := kvcache.WorkerKey{InstanceName: "engine-2", AttnDPRank: 1}

	for _, worker := range []kvcache.WorkerKey{workerA, workerB} {
		delta := kvcache.StagedDelta{ModelName: testModelName,
			Worker: worker,
			Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
		}
		if err := sink.Flush(delta); err != nil {
			t.Fatal(err)
		}
	}

	drop := kvcache.StagedDelta{ModelName: testModelName,
		Worker: workerA,
		Drops:  []kvcache.PlacementDrop{{Hash: 101, Media: []string{"GPU"}, NodeRemoved: false}},
	}
	if err := sink.Flush(drop); err != nil {
		t.Fatal(err)
	}

	// engine-2 仍持有 placement，节点必须保留。
	if !server.Exists(testPrefix + testModelNamespace + "node:101") {
		t.Fatal("node must survive while another worker holds a placement")
	}
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", "engine-2|1|GPU"); got == "" {
		t.Fatal("other worker placement was removed")
	}
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", "engine-1|0|GPU"); got != "" {
		t.Fatal("target placement was not removed")
	}
}

func TestFlushNetDeltaReplacesMediumAndKeepsReverseIndex(t *testing.T) {
	sink, server := newTestSink(t)
	worker := testWorker()
	if err := sink.Flush(kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}); err != nil {
		t.Fatal(err)
	}

	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Drops:  []kvcache.PlacementDrop{{Hash: 101, Media: []string{"GPU"}}},
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "CPU", UpdatedAt: time.Unix(2, 0)}},
	}
	if err := sink.Flush(delta); err != nil {
		t.Fatal(err)
	}
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", "engine-1|0|GPU"); got != "" {
		t.Fatalf("old GPU placement=%q, want removed", got)
	}
	if got := server.HGet(testPrefix+testModelNamespace+"node:101", "engine-1|0|CPU"); got != "2" {
		t.Fatalf("new CPU placement=%q, want 2", got)
	}
	assertSetMembers(t, server, testPrefix+testModelNamespace+"worker:engine-1:0", "101")
}

func TestFlushRejectsConflictingNetDelta(t *testing.T) {
	sink, _ := newTestSink(t)
	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: testWorker(),
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
		Drops:  []kvcache.PlacementDrop{{Hash: 101, Media: []string{"GPU"}}},
	}
	if err := sink.Flush(delta); !errors.Is(err, ErrInvalidDelta) {
		t.Fatalf("error=%v, want ErrInvalidDelta", err)
	}
}

// 自愈路径：内存认为节点仍有其他 placement（NodeRemoved=false），
// 但 Redis 侧实际已只剩 __parent，此时应回收该 key。
func TestFlushReclaimsNodeLeftWithOnlyMetadata(t *testing.T) {
	sink, server := newTestSink(t)
	worker := testWorker()
	put := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}
	if err := sink.Flush(put); err != nil {
		t.Fatal(err)
	}

	drop := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Drops:  []kvcache.PlacementDrop{{Hash: 101, Media: []string{"GPU"}, NodeRemoved: false}},
	}
	if err := sink.Flush(drop); err != nil {
		t.Fatal(err)
	}

	if server.Exists(testPrefix + testModelNamespace + "node:101") {
		t.Fatal("node with only metadata must be reclaimed")
	}
	if got := sink.Metrics().Snapshot().OrphanNodeReclaimed; got != 1 {
		t.Fatalf("OrphanNodeReclaimed=%d, want 1", got)
	}
}

func TestFlushClearedRemovesWorkerFromRegistry(t *testing.T) {
	sink, server := newTestSink(t)
	worker := testWorker()
	put := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Puts: []kvcache.PlacementPut{
			{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)},
			{Hash: 102, Medium: "GPU", UpdatedAt: time.Unix(1, 0)},
		},
	}
	if err := sink.Flush(put); err != nil {
		t.Fatal(err)
	}

	cleared := kvcache.StagedDelta{ModelName: testModelName,
		Worker: worker,
		Drops: []kvcache.PlacementDrop{
			{Hash: 101, Media: []string{"GPU"}, NodeRemoved: true},
			{Hash: 102, Media: []string{"GPU"}, NodeRemoved: true},
		},
		Cleared:     true,
		SeqHi:       7,
		CursorState: "healthy",
	}
	if err := sink.Flush(cleared); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{testPrefix + testModelNamespace + "node:101", testPrefix + testModelNamespace + "node:102", testPrefix + testModelNamespace + "worker:engine-1:0"} {
		if server.Exists(key) {
			t.Fatalf("key %q must be removed by clear", key)
		}
	}
	// 注册表必须同步移除，否则 Layer F 会枚举到一个空 worker。
	if members, _ := server.SMembers(testPrefix + testModelNamespace + "workers"); len(members) != 0 {
		t.Fatalf("registry=%v, want empty", members)
	}
	// 游标仍需保留：Clear Barrier 建立了新的可信基线。
	if got, _ := server.Get(testPrefix + testModelNamespace + "cursor:engine-1:0"); got != "healthy|7" {
		t.Fatalf("cursor=%q, want healthy|7", got)
	}
}

// Clear 一个从未写入过的 worker 必须幂等成功。
func TestFlushClearedOnUnknownWorkerSucceeds(t *testing.T) {
	sink, _ := newTestSink(t)
	delta := kvcache.StagedDelta{ModelName: testModelName, Worker: testWorker(), Cleared: true, SeqHi: 1, CursorState: "healthy"}
	if err := sink.Flush(delta); err != nil {
		t.Fatal(err)
	}
}

func TestFlushEmptyDeltaSkipsRedis(t *testing.T) {
	sink, _ := newTestSink(t)
	if err := sink.Flush(kvcache.StagedDelta{ModelName: testModelName, Worker: testWorker()}); err != nil {
		t.Fatal(err)
	}
	if got := sink.Metrics().Snapshot().FlushTotal; got != 0 {
		t.Fatalf("FlushTotal=%d, want 0 for an empty delta", got)
	}
}

func TestFlushCursorOnlyDeltaPersistsCursor(t *testing.T) {
	sink, server := newTestSink(t)
	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker:      testWorker(),
		SeqHi:       9,
		CursorState: "healthy",
	}
	if err := sink.Flush(delta); err != nil {
		t.Fatal(err)
	}
	if got, err := server.Get(testPrefix + testModelNamespace + "cursor:engine-1:0"); err != nil || got != "healthy|9" {
		t.Fatalf("cursor=%q err=%v, want healthy|9", got, err)
	}
	if ttl := server.TTL(testPrefix + testModelNamespace + "cursor:engine-1:0"); ttl != 72*time.Hour {
		t.Fatalf("cursor TTL=%v, want 72h", ttl)
	}
	members, err := server.ZMembers(testPrefix + testModelNamespace + "cursor-workers")
	if err != nil || len(members) != 1 || members[0] != "engine-1|0" {
		t.Fatalf("cursor registry=%v err=%v, want engine-1|0", members, err)
	}
}

// Pipeline 不是事务：即便前面的 HSET 失败，后面的命令仍可能执行。因此 cursor
// 必须放在业务 Pipeline 之外，且只在 Exec 明确成功后单独写入。
func TestFlushBusinessFailureDoesNotAdvanceCursor(t *testing.T) {
	sink, server := newTestSink(t)
	sink.cfg.MaxRetry = 1
	sink.cfg.RetryBackoff = time.Microsecond

	// 预先放入 String，令本次 HSET 稳定返回 WRONGTYPE。
	if err := server.Set(testPrefix+testModelNamespace+"node:101", "wrong-type"); err != nil {
		t.Fatal(err)
	}
	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: testWorker(),
		Puts: []kvcache.PlacementPut{
			{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)},
		},
		SeqHi:       10,
		CursorState: "healthy",
	}
	if err := sink.Flush(delta); err == nil {
		t.Fatal("expected WRONGTYPE business write failure")
	}
	if server.Exists(testPrefix + testModelNamespace + "cursor:engine-1:0") {
		t.Fatal("cursor advanced despite failed business write")
	}
}

func TestFlushRejectsSeparatorInInstanceName(t *testing.T) {
	sink, _ := newTestSink(t)
	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: kvcache.WorkerKey{InstanceName: "bad|name"},
		Puts:   []kvcache.PlacementPut{{Hash: 1, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}
	if err := sink.Flush(delta); err == nil {
		t.Fatal("expected separator rejection")
	}
}

// Redis 不可用时必须返回错误，让调用方走 Kafka 重投，而不是静默丢数据。
func TestFlushReturnsErrorWhenRedisUnavailable(t *testing.T) {
	sink, server := newTestSink(t)
	server.Close()

	delta := kvcache.StagedDelta{ModelName: testModelName,
		Worker: testWorker(),
		Puts:   []kvcache.PlacementPut{{Hash: 101, Medium: "GPU", UpdatedAt: time.Unix(1, 0)}},
	}
	if err := sink.Flush(delta); err == nil {
		t.Fatal("expected error when Redis is down")
	}
	if got := sink.Metrics().Snapshot().FlushFailed; got != 1 {
		t.Fatalf("FlushFailed=%d, want 1", got)
	}
}

func TestShardIndexIsStableAndBounded(t *testing.T) {
	worker := testWorker()
	first := shardIndex(testModelName, worker, 8)
	for range 100 {
		if got := shardIndex(testModelName, worker, 8); got != first {
			t.Fatalf("shardIndex is not deterministic: %d vs %d", got, first)
		}
	}
	if first < 0 || first >= 8 {
		t.Fatalf("shardIndex=%d out of range", first)
	}
	// 不同 rank 必须能落到不同分片（否则同实例多 rank 会互相阻塞）。
	other := kvcache.WorkerKey{InstanceName: worker.InstanceName, AttnDPRank: 1}
	if shardIndex(testModelName, worker, 8) == shardIndex(testModelName, other, 8) {
		t.Log("note: rank 0 and 1 collided on the same shard; acceptable but reduces parallelism")
	}
}

func TestCheckLeaderEpochReportsMismatch(t *testing.T) {
	sink, server := newTestSink(t)
	if err := server.Set(testPrefix+"kv:leader:epoch", "epoch-2"); err != nil {
		t.Fatal(err)
	}

	sink.CheckLeaderEpoch("epoch-1")
	if got := sink.Metrics().Snapshot().StaleLeaderWriteSuspected; got != 1 {
		t.Fatalf("StaleLeaderWriteSuspected=%d, want 1", got)
	}

	sink.CheckLeaderEpoch("epoch-2")
	if got := sink.Metrics().Snapshot().StaleLeaderWriteSuspected; got != 1 {
		t.Fatalf("matching epoch must not report: got %d", got)
	}
}

func assertSetMembers(t *testing.T, server *miniredis.Miniredis, key string, want ...string) {
	t.Helper()
	got, err := server.SMembers(key)
	if err != nil {
		t.Fatalf("SMembers(%q): %v", key, err)
	}
	if len(got) != len(want) {
		t.Fatalf("set %q=%v, want %v", key, got, want)
	}
	index := make(map[string]struct{}, len(got))
	for _, member := range got {
		index[member] = struct{}{}
	}
	for _, member := range want {
		if _, exists := index[member]; !exists {
			t.Fatalf("set %q=%v, missing %q", key, got, member)
		}
	}
}
