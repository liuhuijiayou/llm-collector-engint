package kvsnapshot

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"github.com/go-redis/redis/v7"
	"github.com/vmihailenco/msgpack/v5"
)

type memoryCommands struct {
	mu          sync.Mutex
	values      map[string][]byte
	expirations map[string]time.Duration
	beforeEval  func()
	delArgSizes []int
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
	m.delArgSizes = append(m.delArgSizes, len(keys))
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
	if len(keys) != 1 || len(args) != 2 {
		return redis.NewCmdResult(nil, errors.New("unexpected publish arguments"))
	}
	expected, okExpected := args[0].(string)
	var next []byte
	switch typed := args[1].(type) {
	case []byte:
		next = append([]byte(nil), typed...)
	case string:
		next = []byte(typed)
	default:
		return redis.NewCmdResult(nil, errors.New("invalid publish arguments"))
	}
	if !okExpected {
		return redis.NewCmdResult(nil, errors.New("invalid publish arguments"))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current := string(m.values[keys[0]])
	if current != expected {
		return redis.NewCmdResult(int64(0), nil)
	}
	m.values[keys[0]] = next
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
		pointer, _, _, _ := store.pointerForPublish()
		generations = append(generations, pointer.Active)
	}
	pointer, _, _, err := store.pointerForPublish()
	if err != nil || pointer.Active == "" || pointer.Previous == "" || pointer.Active == pointer.Previous {
		t.Fatalf("pointer=%+v err=%v", pointer, err)
	}
	commands.mu.Lock()
	_, oldestManifestExists := commands.values[store.manifestKey(generations[0])]
	commands.mu.Unlock()
	if oldestManifestExists {
		t.Fatalf("oldest generation %q was not deleted", generations[0])
	}
	for key, expiration := range commands.expirations {
		if key != store.pointerKey() && expiration <= 0 {
			t.Fatalf("generation key %q has no orphan TTL", key)
		}
	}
	for _, size := range commands.delArgSizes {
		if size > 1 {
			t.Fatalf("cross-shard DEL used %d keys", size)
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

type failingEvalCommands struct{ *memoryCommands }

type failAfterSetCommands struct {
	*memoryCommands
	remaining int
}

type retryCleanupCommands struct {
	*memoryCommands
	failEval bool
	failDel  bool
}

func (f failingCommands) Set(string, interface{}, time.Duration) *redis.StatusCmd {
	return redis.NewStatusResult("", errors.New("redis unavailable"))
}

func (f failingReadCommands) Get(string) *redis.StringCmd {
	return redis.NewStringResult("", errors.New("redis unavailable"))
}

func (f failingEvalCommands) Eval(string, []string, ...interface{}) *redis.Cmd {
	return redis.NewCmdResult(nil, errors.New("eval unavailable"))
}

func (f *failAfterSetCommands) Set(key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	if f.remaining == 0 {
		return redis.NewStatusResult("", errors.New("set unavailable"))
	}
	f.remaining--
	return f.memoryCommands.Set(key, value, expiration)
}

func (c *retryCleanupCommands) Eval(script string, keys []string, args ...interface{}) *redis.Cmd {
	if c.failEval {
		c.failEval = false
		return redis.NewCmdResult(nil, errors.New("eval unavailable"))
	}
	return c.memoryCommands.Eval(script, keys, args...)
}

func (c *retryCleanupCommands) Del(keys ...string) *redis.IntCmd {
	if c.failDel {
		c.failDel = false
		return redis.NewIntResult(0, errors.New("del unavailable"))
	}
	return c.memoryCommands.Del(keys...)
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

func TestRunnerDefaultsToTenMinuteInterval(t *testing.T) {
	store, err := New(newMemoryCommands(), Config{Prefix: "test-"})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(store, kvcache.NewCache(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if runner.interval != 10*time.Minute {
		t.Fatalf("interval=%v, want 10m", runner.interval)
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
		competing, marshalErr := msgpack.Marshal(generationPointer{
			Version: pointerVersion, Active: "competing-generation",
		})
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		commands.mu.Lock()
		commands.values[store.pointerKey()] = competing
		commands.mu.Unlock()
	}
	if err := store.Save(context.Background(), cache); !errors.Is(err, ErrSnapshotPublishConflict) {
		t.Fatalf("Save() err=%v, want ErrSnapshotPublishConflict", err)
	}
	pointer, _, _, err := store.pointerForPublish()
	if err != nil || pointer.Active != "competing-generation" {
		t.Fatalf("pointer=%+v err=%v", pointer, err)
	}
}

func TestSaveCleansGenerationWhenPublishFails(t *testing.T) {
	commands := &failingEvalCommands{newMemoryCommands()}
	store, err := New(commands, Config{Prefix: "test-", ChunkSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), kvcache.NewCache()); err == nil {
		t.Fatal("Save() succeeded with failing publish")
	}
	assertNoGenerationKeys(t, commands.memoryCommands, store.prefix)
}

func TestSaveCleansPartialGenerationWhenWriteFails(t *testing.T) {
	commands := &failAfterSetCommands{memoryCommands: newMemoryCommands(), remaining: 1}
	store, err := New(commands, Config{Prefix: "test-", ChunkSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), kvcache.NewCache()); err == nil {
		t.Fatal("Save() succeeded with failing manifest write")
	}
	assertNoGenerationKeys(t, commands.memoryCommands, store.prefix)
}

func TestSaveRetriesFailedGenerationCleanup(t *testing.T) {
	commands := &retryCleanupCommands{
		memoryCommands: newMemoryCommands(), failEval: true, failDel: true,
	}
	store, err := New(commands, Config{Prefix: "test-", ChunkSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	cache := kvcache.NewCache()
	if err := store.Save(context.Background(), cache); err == nil {
		t.Fatal("first Save() succeeded with failing publish")
	}
	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}

	commands.mu.Lock()
	manifestCount := 0
	for key := range commands.values {
		if strings.HasPrefix(key, store.prefix+"gen:") && strings.HasSuffix(key, ":manifest") {
			manifestCount++
		}
	}
	commands.mu.Unlock()
	if manifestCount != 1 {
		t.Fatalf("manifest count=%d, want only the active generation", manifestCount)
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
	pointer, _, _, _ := store.pointerForPublish()
	commands.mu.Lock()
	delete(commands.values, store.chunkKey(pointer.Active, 0))
	commands.mu.Unlock()

	restored := kvcache.NewCache()
	result := store.RecoverApproximate(context.Background(), restored)
	if result.Err != nil || result.Source != RecoverySourcePrevious || result.Generation == "" {
		t.Fatalf("RecoverApproximate() result=%+v", result)
	}
	assertRestoredPlacement(t, restored, "model-a", worker, 101)
}

func TestLoadAndSaveMigrateLegacyPointers(t *testing.T) {
	commands := newMemoryCommands()
	store, _ := New(commands, Config{Prefix: "test-", ChunkSize: 64})
	cache := kvcache.NewCache()
	worker := kvcache.WorkerKey{PodIP: "engine-a", RankID: 0}
	_, _ = cache.ApplyBatch("model-a", worker, storedBatch(101))
	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}
	pointer, _, _, _ := store.pointerForPublish()
	commands.mu.Lock()
	delete(commands.values, store.pointerKey())
	commands.values[store.legacyActiveKey()] = []byte(pointer.Active)
	commands.mu.Unlock()

	restored := kvcache.NewCache()
	if found, err := store.Load(context.Background(), restored); err != nil || !found {
		t.Fatalf("Load() found=%v err=%v", found, err)
	}
	assertRestoredPlacement(t, restored, "model-a", worker, 101)

	if err := store.Save(context.Background(), cache); err != nil {
		t.Fatal(err)
	}
	commands.mu.Lock()
	_, activeExists := commands.values[store.legacyActiveKey()]
	_, pointerExists := commands.values[store.pointerKey()]
	commands.mu.Unlock()
	if activeExists || !pointerExists {
		t.Fatalf("legacy active exists=%v pointer exists=%v", activeExists, pointerExists)
	}
}

func assertNoGenerationKeys(t *testing.T, commands *memoryCommands, prefix string) {
	t.Helper()
	commands.mu.Lock()
	defer commands.mu.Unlock()
	for key := range commands.values {
		if strings.HasPrefix(key, prefix+"gen:") {
			t.Fatalf("orphan generation key remains: %s", key)
		}
	}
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
