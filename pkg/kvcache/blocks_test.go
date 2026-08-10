package kvcache

import (
	"errors"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

// seedBlocks 在指定 role 的模型分片里预置一组 KV 事件，便于 ListBlocks 测试
// 跳过 Kafka/cursor 链路快速构造场景。
func seedBlocks(t *testing.T, svc *Service, modelName string, role ScheduleRole, worker WorkerKey, events ...kvevent.KVEvent) {
	t.Helper()
	model := svc.cache.getOrCreateModel(ModelKey{ModelName: modelName, Role: role})
	model.lifecycleMu.RLock()
	state := model.getOrCreateWorker(worker)
	state.mu.Lock()
	if err := svc.cache.applyBatchDirectLocked(worker, batchOf(events...), state); err != nil {
		t.Fatal(err)
	}
	state.mu.Unlock()
	model.lifecycleMu.RUnlock()
}

func TestListBlocksValidation(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))

	for _, tc := range []struct {
		name  string
		query BlockQuery
		want  error
	}{
		{"empty model", BlockQuery{Role: ScheduleRolePD}, ErrInvalidModelName},
		{"unspecified role", BlockQuery{ModelName: testModelName, Role: ScheduleRoleUnspecified}, ErrInvalidRole},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.ListBlocks(tc.query)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestListBlocksModelNotFound(t *testing.T) {
	svc := New(nil)
	_, err := svc.ListBlocks(BlockQuery{ModelName: "missing", Role: ScheduleRolePD})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("err = %v, want ErrModelNotFound", err)
	}
}

func TestListBlocksAllWorkers(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-b", RankID: 1}, storedKVEvent([]int64{201, 202}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101, 102}, nil, "GPU"))

	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 2 {
		t.Fatalf("workers = %d, want 2", len(result.Workers))
	}
	if w := result.Workers[0].Worker; w.PodIP != "engine-a" || w.RankID != 0 {
		t.Fatalf("first worker = %+v, want engine-a/0", w)
	}
	if w := result.Workers[1].Worker; w.PodIP != "engine-b" || w.RankID != 1 {
		t.Fatalf("second worker = %+v, want engine-b/1", w)
	}
	if result.ReturnedBlocks != 4 {
		t.Fatalf("returned_blocks = %d, want 4", result.ReturnedBlocks)
	}
}

func TestListBlocksByPodIP(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 1}, storedKVEvent([]int64{201}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-b", RankID: 0}, storedKVEvent([]int64{301}, nil, "GPU"))

	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD, PodIP: "engine-a"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 2 {
		t.Fatalf("workers = %d, want 2", len(result.Workers))
	}
	for _, w := range result.Workers {
		if w.Worker.PodIP != "engine-a" {
			t.Fatalf("worker pod_ip = %q, want engine-a", w.Worker.PodIP)
		}
	}
}

func TestListBlocksByPodAndRank(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 1}, storedKVEvent([]int64{201}, nil, "GPU"))

	rank := 1
	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD, PodIP: "engine-a", RankID: &rank})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 1 || result.Workers[0].Worker.RankID != 1 {
		t.Fatalf("workers = %+v, want single worker rank 1", result.Workers)
	}
}

// rank_id=0 是合法 Rank，应被当作有效过滤值而非「未指定」。
func TestListBlocksRankZeroIsValidFilter(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 1}, storedKVEvent([]int64{201}, nil, "GPU"))

	rank := 0
	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD, PodIP: "engine-a", RankID: &rank})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 1 || result.Workers[0].Worker.RankID != 0 {
		t.Fatalf("workers = %+v, want single worker rank 0", result.Workers)
	}
}

func TestListBlocksEmptyResult(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))

	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD, PodIP: "engine-missing"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 0 || result.ReturnedBlocks != 0 {
		t.Fatalf("result = %+v, want empty", result)
	}
}

func TestListBlocksRoleIsolated(t *testing.T) {
	svc := New(nil)
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-pd", RankID: 0}, storedKVEvent([]int64{101}, nil, "GPU"))
	seedBlocks(t, svc, testModelName, ScheduleRolePrefill,
		WorkerKey{PodIP: "engine-prefill", RankID: 0}, storedKVEvent([]int64{201}, nil, "GPU"))

	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 1 || result.Workers[0].Worker.PodIP != "engine-pd" {
		t.Fatalf("result = %+v, want only engine-pd", result)
	}
}

func TestListBlocksBlockDetail(t *testing.T) {
	svc := New(nil)
	parent := int64(100)
	fixedNow := time.Unix(1700000000, 0)
	svc.cache.now = func() time.Time { return fixedNow }
	seedBlocks(t, svc, testModelName, ScheduleRolePD,
		WorkerKey{PodIP: "engine-a", RankID: 0},
		storedKVEvent([]int64{101}, &parent, "GPU"),
		storedKVEvent([]int64{102}, nil, "CPU"))

	result, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workers) != 1 || result.Workers[0].TotalBlocks != 2 {
		t.Fatalf("result = %+v, want 1 worker 2 blocks", result)
	}
	blocks := result.Workers[0].Blocks
	if blocks[0].Hash != 101 || blocks[1].Hash != 102 {
		t.Fatalf("block order = [%d, %d], want [101, 102]", blocks[0].Hash, blocks[1].Hash)
	}
	if blocks[0].ParentHash == nil || *blocks[0].ParentHash != 100 {
		t.Fatalf("block 101 parent = %v, want 100", blocks[0].ParentHash)
	}
	if blocks[1].ParentHash != nil {
		t.Fatalf("block 102 parent = %v, want nil", blocks[1].ParentHash)
	}
	if len(blocks[0].Media) != 1 || blocks[0].Media[0] != "GPU" {
		t.Fatalf("block 101 media = %v, want [GPU]", blocks[0].Media)
	}
	if len(blocks[1].Media) != 1 || blocks[1].Media[0] != "CPU" {
		t.Fatalf("block 102 media = %v, want [CPU]", blocks[1].Media)
	}
	if !blocks[0].UpdatedAt.Equal(fixedNow) {
		t.Fatalf("block 101 updated_at = %v, want %v", blocks[0].UpdatedAt, fixedNow)
	}
}

// ListBlocks 不应刷新 Worker 的 lastAccess，避免污染 LRU 淘汰序。
func TestListBlocksDoesNotTouchLastAccess(t *testing.T) {
	svc := New(nil)
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	seedBlocks(t, svc, testModelName, ScheduleRolePD, worker, storedKVEvent([]int64{101}, nil, "GPU"))

	model, _ := svc.cache.findModel(ModelKey{ModelName: testModelName, Role: ScheduleRolePD})
	state, _ := model.findWorker(worker)
	before := state.lastAccess()

	if _, err := svc.ListBlocks(BlockQuery{ModelName: testModelName, Role: ScheduleRolePD}); err != nil {
		t.Fatal(err)
	}
	if got := state.lastAccess(); !got.Equal(before) {
		t.Fatalf("lastAccess changed to %v, want %v", got, before)
	}
}
