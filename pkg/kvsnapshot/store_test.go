package kvsnapshot

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"github.com/go-redis/redis/v7"
)

type memoryCommands struct {
	mu          sync.Mutex
	values      map[string][]byte
	expirations map[string]time.Duration
	beforeEval  func()
}

func newMemoryCommands() *memoryCommands {
	return &memoryCommands{values: make(map[string][]byte), expirations: make(map[string]time.Duration)}
}

func (m *memoryCommands) Get(key string) *redis.StringCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	value, exists := m.values[key]
	if !exists {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(string(value), nil)
}

func (m *memoryCommands) Set(key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch typed := value.(type) {
	case []byte:
		m.values[key] = append([]byte(nil), typed...)
	case string:
		m.values[key] = []byte(typed)
	default:
		return redis.NewStatusResult("", errors.New("unsupported value"))
	}
	m.expirations[key] = expiration
	return redis.NewStatusResult("OK", nil)
}

func (m *memoryCommands) Del(keys ...string) *redis.IntCmd {
	m.mu.Lock()
	defer m.mu.Unlock()
	var removed int64
	for _, key := range keys {
		if _, exists := m.values[key]; exists {
			delete(m.values, key)
			delete(m.expirations, key)
			removed++
		}
	}
	return redis.NewIntResult(removed, nil)
}

func (m *memoryCommands) Eval(_ string, keys []string, args ...interface{}) *redis.Cmd {
	if m.beforeEval != nil {
		m.beforeEval()
	}
	if len(keys) != 2 || len(args) != 2 {
		return redis.NewCmdResult(nil, errors.New("unexpected publish arguments"))
	}
	expected, okExpected := args[0].(string)
	generation, okGeneration := args[1].(string)
	if !okExpected || !okGeneration {
		return redis.NewCmdResult(nil, errors.New("invalid publish arguments"))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := string(m.values[keys[0]])
	if current != expected {
		return redis.NewCmdResult(int64(0), nil)
	}
	if current == "" {
		delete(m.values, keys[1])
		delete(m.expirations, keys[1])
	} else {
		m.values[keys[1]] = []byte(current)
		m.expirations[keys[1]] = 0
	}
	m.values[keys[0]] = []byte(generation)
	m.expirations[keys[0]] = 0
	return redis.NewCmdResult(int64(1), nil)
}

func TestStoreRoundTripAndRetainsTwoGenerations(t *testing.T) {
	commands := newMemoryCommands()
	store, err := New(commands, Config{Prefix: "test-", ChunkSize: 32})
	if err != nil {
		t.Fatal(err)
	}
	cache := kvcache.NewCache()
	worker := kvcache.WorkerKey{PodIP: "engine-a", RankID: 0}
	if _, err := cache.ApplyBatch("model-a", worker, storedBatch(101)); err != nil {
		t.Fatal(err)
	}

	generations := make([]string, 0, 3)
	for index := 0; index < 3; index++ {
		if err := store.Save(context.Background(), cache); err != nil {
			t.Fatal(err)
		}
		active, _ := store.optionalString(store.activeKey())
		generations = append(generations, active)
	}
	active, _ := store.optionalString(store.activeKey())
	previous, _ := store.optionalString(store.previousKey())
	if active == "" || previous == "" || active == previous {
		t.Fatalf("active=%q previous=%q", active, previous)
	}
	commands.mu.Lock()
	_, oldestManifestExists := commands.values[store.manifestKey(generations[0])]
	commands.mu.Unlock()
	if oldestManifestExists {
		t.Fatalf("oldest generation %q was not deleted", generations[0])
	}
	for key, expiration := range commands.expirations {
		if key != store.activeKey() && key != store.previousKey() && expiration <= 0 {
			t.Fatalf("generation key %q has no orphan TTL", key)
		}
	}

	restored := kvcache.NewCache()
	found, err := store.Load(context.Background(), restored)
	if err != nil || !found {
		t.Fatalf("Load() found=%v err=%v", found, err)
	}
	assertRestoredPlacement(t, restored, "model-a", worker, 101)
}

type blockingCommands struct {
	*memoryCommands
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

type failingCommands struct{ *memoryCommands }

type failingReadCommands struct{ *memoryCommands }

func (f failingCommands) Set(string, interface{}, time.Duration) *redis.StatusCmd {
	return redis.NewStatusResult("", errors.New("redis unavailable"))
}

func (f failingReadCommands) Get(string) *redis.StringCmd {
	return redis.NewStringResult("", errors.New("redis unavailable"))
}

func (b *blockingCommands) Set(key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.memoryCommands.Set(key, value, expiration)
}

func TestRunnerSkipsOverlappingSnapshot(t *testing.T) {
	commands := &blockingCommands{
		memoryCommands: newMemoryCommands(),
		entered:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	store, err := New(commands, Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(store, kvcache.NewCache(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- runner.SaveNow(context.Background()) }()
	<-commands.entered
	if err := runner.SaveNow(context.Background()); !errors.Is(err, ErrSnapshotInProgress) {
		t.Fatalf("overlapping SaveNow() err=%v, want ErrSnapshotInProgress", err)
	}
	close(commands.release)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	stats := runner.Stats()
	if stats.Attempts != 1 || stats.Succeeded != 1 || stats.Failed != 0 || stats.Skipped != 1 || stats.LastDuration <= 0 {
		t.Fatalf("runner stats=%+v", stats)
	}
}

func TestRunnerRecordsSnapshotFailure(t *testing.T) {
	store, err := New(failingCommands{newMemoryCommands()}, Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(store, kvcache.NewCache(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.SaveNow(context.Background()); err == nil {
		t.Fatal("SaveNow() succeeded with failing Redis")
	}
	stats := runner.Stats()
	if stats.Attempts != 1 || stats.Succeeded != 0 || stats.Failed != 1 || stats.Skipped != 0 || stats.LastDuration <= 0 {
		t.Fatalf("runner stats=%+v", stats)
	}
}

func TestSaveRejectsConcurrentActivePointerChange(t *testing.T) {
	commands := newMemoryCommands()
	store, err := New(commands, Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	cache := kvcache.NewCache()
	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}
	commands.beforeEval = func() {
		commands.beforeEval = nil
		commands.mu.Lock()
		commands.values[store.activeKey()] = []byte("competing-generation")
		commands.mu.Unlock()
	}
	if err := store.Save(context.Background(), cache); !errors.Is(err, ErrSnapshotPublishConflict) {
		t.Fatalf("Save() err=%v, want ErrSnapshotPublishConflict", err)
	}
	active, err := store.optionalString(store.activeKey())
	if err != nil || active != "competing-generation" {
		t.Fatalf("active=%q err=%v", active, err)
	}
}

func TestLoadFallsBackToPreviousGeneration(t *testing.T) {
	commands := newMemoryCommands()
	store, _ := New(commands, Config{Prefix: "test-", ChunkSize: 64})
	cache := kvcache.NewCache()
	worker := kvcache.WorkerKey{PodIP: "engine-a", RankID: 0}
	_, _ = cache.ApplyBatch("model-a", worker, storedBatch(101))
	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}
	_, _ = cache.ApplyBatch("model-a", worker, storedBatch(102))
	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}
	active, _ := store.optionalString(store.activeKey())
	commands.mu.Lock()
	delete(commands.values, store.chunkKey(active, 0))
	commands.mu.Unlock()

	restored := kvcache.NewCache()
	result := store.RecoverApproximate(context.Background(), restored)
	if result.Err != nil || result.Source != RecoverySourcePrevious || result.Generation == "" {
		t.Fatalf("RecoverApproximate() result=%+v", result)
	}
	assertRestoredPlacement(t, restored, "model-a", worker, 101)
}

func TestRecoverApproximateUsesEmptyCacheWhenRedisFails(t *testing.T) {
	store, err := New(failingReadCommands{newMemoryCommands()}, Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	cache := kvcache.NewCache()
	result := store.RecoverApproximate(context.Background(), cache)
	if result.Source != RecoverySourceEmpty || result.Generation != "" || result.Err == nil {
		t.Fatalf("RecoverApproximate() result=%+v", result)
	}
	if result.Duration <= 0 {
		t.Fatalf("RecoverApproximate() duration=%v", result.Duration)
	}
	if !cache.Empty() {
		t.Fatal("failed approximate recovery modified cache")
	}
}

func TestRecoverApproximateReportsEmptyWhenNoSnapshotExists(t *testing.T) {
	store, err := New(newMemoryCommands(), Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	result := store.RecoverApproximate(context.Background(), kvcache.NewCache())
	if result.Source != RecoverySourceEmpty || result.Generation != "" || result.Err != nil {
		t.Fatalf("RecoverApproximate() result=%+v", result)
	}
}

func assertRestoredPlacement(t *testing.T, cache *kvcache.Cache, modelName string, worker kvcache.WorkerKey, hash kvcache.PrefixHash) {
	t.Helper()
	nodes, workerHashes := cache.Snapshot(modelName)
	node := nodes[hash]
	if node == nil {
		t.Fatalf("restored snapshot misses node %d", hash)
	}
	found := false
	for key := range node.Placements {
		found = found || key.Worker == worker
	}
	if !found {
		t.Fatalf("restored node %d misses worker %+v", hash, worker)
	}
	if _, exists := workerHashes[worker][hash]; !exists {
		t.Fatalf("restored reverse index misses worker %+v hash %d", worker, hash)
	}
}

func storedBatch(hash int64) kvevent.KVEventBatch {
	return kvevent.KVEventBatch{Events: []kvevent.KVEvent{{
		Kind: kvevent.KindBlockStored, Hashes: []int64{hash}, Medium: "GPU",
	}}}
}
