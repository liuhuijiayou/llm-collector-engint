package kvcache

import (
	"fmt"
	"sort"
	"time"
)

const (
	fullSnapshotVersionV1 uint32 = 1
	fullSnapshotVersionV2 uint32 = 2
	FullSnapshotVersion   uint32 = 3
)

// FullSnapshot 是周期性 Redis checkpoint 使用的唯一规范格式。
// v2 按 Worker 保存 PrefixHash，使 ParentHash 只需在 Worker 内一致。
type FullSnapshot struct {
	Version         uint32
	CreatedAtUnixMs int64
	Models          []SnapshotModel
}

type SnapshotModel struct {
	Name    string
	Role    ScheduleRole
	Nodes   []SnapshotNode   // v1 compatibility
	Workers []SnapshotWorker // v2 canonical representation
}

// SnapshotNode 与 SnapshotPlacement 仅用于读取历史 v1 checkpoint。
type SnapshotNode struct {
	Hash       PrefixHash
	ParentHash *PrefixHash
	Placements []SnapshotPlacement
}

type SnapshotPlacement struct {
	Worker          WorkerKey
	Medium          string
	UpdatedAtUnixMs int64
}

type SnapshotWorker struct {
	Worker   WorkerKey
	Prefixes []SnapshotPrefix
}

type SnapshotPrefix struct {
	Hash            PrefixHash
	ParentHash      *PrefixHash
	UpdatedAtUnixMs int64
	Media           []string
	Placements      []SnapshotMedium // v2 compatibility
}

type SnapshotMedium struct {
	Medium          string
	UpdatedAtUnixMs int64
}

// ExportFullSnapshot 深拷贝当前内存状态。不同模型和 Worker 之间允许有轻微
// 时间偏差，因为 placement checkpoint 是 best-effort。
func (c *Cache) ExportFullSnapshot(createdAtUnixMs int64) FullSnapshot {
	snapshot := FullSnapshot{Version: FullSnapshotVersion, CreatedAtUnixMs: createdAtUnixMs}
	c.models.Range(func(key, value any) bool {
		modelKey := key.(ModelKey)
		model := value.(*ModelCache)
		model.lifecycleMu.RLock()
		workers := make([]SnapshotWorker, 0)
		model.workers.Range(func(workerKey, workerValue any) bool {
			worker := workerKey.(WorkerKey)
			state := workerValue.(*WorkerState)
			state.mu.RLock()
			prefixes := make([]SnapshotPrefix, 0, len(state.prefixes))
			for hash, prefix := range state.prefixes {
				media := sortedMedia(prefix.Media)
				prefixes = append(prefixes, SnapshotPrefix{
					Hash: hash, ParentHash: clonePrefixHash(prefix.ParentHash),
					UpdatedAtUnixMs: prefix.UpdatedAt.UnixMilli(), Media: media,
				})
			}
			state.mu.RUnlock()
			if len(prefixes) == 0 {
				return true
			}
			sort.Slice(prefixes, func(i, j int) bool { return prefixes[i].Hash < prefixes[j].Hash })
			workers = append(workers, SnapshotWorker{Worker: worker, Prefixes: prefixes})
			return true
		})
		model.lifecycleMu.RUnlock()
		if len(workers) == 0 {
			return true
		}
		sort.Slice(workers, func(i, j int) bool {
			if workers[i].Worker.PodIP != workers[j].Worker.PodIP {
				return workers[i].Worker.PodIP < workers[j].Worker.PodIP
			}
			return workers[i].Worker.RankID < workers[j].Worker.RankID
		})
		snapshot.Models = append(snapshot.Models, SnapshotModel{Name: modelKey.ModelName, Role: modelKey.Role, Workers: workers})
		return true
	})
	sort.Slice(snapshot.Models, func(i, j int) bool {
		if snapshot.Models[i].Name != snapshot.Models[j].Name {
			return snapshot.Models[i].Name < snapshot.Models[j].Name
		}
		return snapshot.Models[i].Role < snapshot.Models[j].Role
	})
	return snapshot
}

// RestoreFullSnapshot 用完整 checkpoint 重建空 Cache，同时兼容 v1 checkpoint。
func (c *Cache) RestoreFullSnapshot(snapshot FullSnapshot) error {
	if snapshot.Version != fullSnapshotVersionV1 && snapshot.Version != fullSnapshotVersionV2 && snapshot.Version != FullSnapshotVersion {
		return fmt.Errorf("kvcache: unsupported full snapshot version %d", snapshot.Version)
	}
	if !c.Empty() {
		return fmt.Errorf("kvcache: RestoreFullSnapshot requires an empty cache")
	}
	type preparedModel struct {
		key     ModelKey
		workers map[WorkerKey]*WorkerState
	}
	prepared := make([]preparedModel, 0, len(snapshot.Models))
	seenModels := make(map[ModelKey]struct{}, len(snapshot.Models))
	for _, modelSnapshot := range snapshot.Models {
		if err := validateModelName(modelSnapshot.Name); err != nil {
			return err
		}
		key := ModelKey{ModelName: modelSnapshot.Name, Role: modelSnapshot.Role}
		if _, exists := seenModels[key]; exists {
			return fmt.Errorf("kvcache: duplicate snapshot model %q role %d", modelSnapshot.Name, modelSnapshot.Role)
		}
		seenModels[key] = struct{}{}
		var workers map[WorkerKey]*WorkerState
		var err error
		if snapshot.Version == fullSnapshotVersionV1 {
			workers, err = workersFromV1Snapshot(modelSnapshot.Nodes)
		} else if snapshot.Version == fullSnapshotVersionV2 {
			workers, err = workersFromV2Snapshot(modelSnapshot.Workers)
		} else {
			workers, err = workersFromV3Snapshot(modelSnapshot.Workers)
		}
		if err != nil {
			return err
		}
		prepared = append(prepared, preparedModel{key: key, workers: workers})
	}
	for _, model := range prepared {
		if err := c.restoreModelWorkers(model.key, model.workers); err != nil {
			return err
		}
	}
	return nil
}

func workersFromV2Snapshot(snapshotWorkers []SnapshotWorker) (map[WorkerKey]*WorkerState, error) {
	converted := make([]SnapshotWorker, len(snapshotWorkers))
	for workerIndex, snapshotWorker := range snapshotWorkers {
		converted[workerIndex].Worker = snapshotWorker.Worker
		converted[workerIndex].Prefixes = make([]SnapshotPrefix, len(snapshotWorker.Prefixes))
		for prefixIndex, snapshotPrefix := range snapshotWorker.Prefixes {
			convertedPrefix := SnapshotPrefix{
				Hash: snapshotPrefix.Hash, ParentHash: clonePrefixHash(snapshotPrefix.ParentHash),
				Media: make([]string, 0, len(snapshotPrefix.Placements)),
			}
			for _, placement := range snapshotPrefix.Placements {
				convertedPrefix.Media = append(convertedPrefix.Media, placement.Medium)
				if placement.UpdatedAtUnixMs > convertedPrefix.UpdatedAtUnixMs {
					convertedPrefix.UpdatedAtUnixMs = placement.UpdatedAtUnixMs
				}
			}
			converted[workerIndex].Prefixes[prefixIndex] = convertedPrefix
		}
	}
	return workersFromV3Snapshot(converted)
}

func workersFromV3Snapshot(snapshotWorkers []SnapshotWorker) (map[WorkerKey]*WorkerState, error) {
	workers := make(map[WorkerKey]*WorkerState, len(snapshotWorkers))
	for _, snapshotWorker := range snapshotWorkers {
		if _, exists := workers[snapshotWorker.Worker]; exists {
			return nil, fmt.Errorf("kvcache: duplicate snapshot worker %+v", snapshotWorker.Worker)
		}
		state := newWorkerState()
		for _, snapshotPrefix := range snapshotWorker.Prefixes {
			if _, exists := state.prefixes[snapshotPrefix.Hash]; exists {
				return nil, fmt.Errorf("kvcache: duplicate snapshot prefix %d for worker %+v", snapshotPrefix.Hash, snapshotWorker.Worker)
			}
			prefix := &WorkerPrefix{
				ParentHash: clonePrefixHash(snapshotPrefix.ParentHash),
				UpdatedAt:  time.UnixMilli(snapshotPrefix.UpdatedAtUnixMs),
				Media:      make(map[string]struct{}),
			}
			for _, medium := range snapshotPrefix.Media {
				if medium == "" {
					return nil, fmt.Errorf("kvcache: snapshot prefix %d has empty medium", snapshotPrefix.Hash)
				}
				if _, exists := prefix.Media[medium]; exists {
					return nil, fmt.Errorf("kvcache: duplicate snapshot medium %q for prefix %d worker %+v", medium, snapshotPrefix.Hash, snapshotWorker.Worker)
				}
				prefix.Media[medium] = struct{}{}
			}
			if len(prefix.Media) == 0 {
				return nil, fmt.Errorf("kvcache: snapshot prefix %d has no placements", snapshotPrefix.Hash)
			}
			state.prefixes[snapshotPrefix.Hash] = prefix
		}
		if len(state.prefixes) == 0 {
			return nil, fmt.Errorf("kvcache: snapshot worker %+v has no prefixes", snapshotWorker.Worker)
		}
		workers[snapshotWorker.Worker] = state
	}
	return workers, nil
}

func workersFromV1Snapshot(nodes []SnapshotNode) (map[WorkerKey]*WorkerState, error) {
	workers := make(map[WorkerKey]*WorkerState)
	seenNodes := make(map[PrefixHash]struct{}, len(nodes))
	for _, snapshotNode := range nodes {
		if _, exists := seenNodes[snapshotNode.Hash]; exists {
			return nil, fmt.Errorf("kvcache: duplicate snapshot node %d", snapshotNode.Hash)
		}
		seenNodes[snapshotNode.Hash] = struct{}{}
		if len(snapshotNode.Placements) == 0 {
			return nil, fmt.Errorf("kvcache: snapshot node %d has no placements", snapshotNode.Hash)
		}
		for _, snapshotPlacement := range snapshotNode.Placements {
			state := workers[snapshotPlacement.Worker]
			if state == nil {
				state = newWorkerState()
				workers[snapshotPlacement.Worker] = state
			}
			prefix := state.prefixes[snapshotNode.Hash]
			if prefix == nil {
				prefix = &WorkerPrefix{ParentHash: clonePrefixHash(snapshotNode.ParentHash), Media: make(map[string]struct{})}
				state.prefixes[snapshotNode.Hash] = prefix
			}
			if _, exists := prefix.Media[snapshotPlacement.Medium]; exists {
				return nil, fmt.Errorf("kvcache: duplicate snapshot placement for node %d worker %+v medium %q", snapshotNode.Hash, snapshotPlacement.Worker, snapshotPlacement.Medium)
			}
			prefix.Media[snapshotPlacement.Medium] = struct{}{}
			updatedAt := time.UnixMilli(snapshotPlacement.UpdatedAtUnixMs)
			if updatedAt.After(prefix.UpdatedAt) {
				prefix.UpdatedAt = updatedAt
			}
		}
	}
	return workers, nil
}
