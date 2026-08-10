package kvcache

import (
	"fmt"
	"sort"
)

// ListBlocks 枚举指定 Model/Role/Pod/Rank 范围内 Worker 持有的全部 Block 明细。
//
// 不刷新 Worker 的 lastAccess：本接口用于排查/诊断，不应干扰 LRU 淘汰序。
// 按 (ModelName, Role) 找不到模型分片时返回 ErrModelNotFound；Role 为
// ScheduleRoleUnspecified 时返回 ErrInvalidRole。
func (c *Cache) ListBlocks(query BlockQuery) (BlockQueryResult, error) {
	if err := validateModelName(query.ModelName); err != nil {
		return BlockQueryResult{}, err
	}
	if query.Role == ScheduleRoleUnspecified {
		return BlockQueryResult{}, ErrInvalidRole
	}
	model, ok := c.findModel(ModelKey{ModelName: query.ModelName, Role: query.Role})
	if !ok {
		return BlockQueryResult{}, fmt.Errorf("%w: %q", ErrModelNotFound, query.ModelName)
	}

	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()

	var workers []WorkerBlocks
	switch {
	case query.PodIP != "" && query.RankID != nil:
		wk := WorkerKey{PodIP: query.PodIP, RankID: *query.RankID}
		if state, ok := model.findWorker(wk); ok {
			if wb := snapshotWorkerBlocks(wk, state); wb.TotalBlocks > 0 {
				workers = append(workers, wb)
			}
		}
	case query.PodIP != "":
		model.workers.Range(func(k, v any) bool {
			wk := k.(WorkerKey)
			if wk.PodIP != query.PodIP {
				return true
			}
			if wb := snapshotWorkerBlocks(wk, v.(*WorkerState)); wb.TotalBlocks > 0 {
				workers = append(workers, wb)
			}
			return true
		})
	default:
		model.workers.Range(func(k, v any) bool {
			wk := k.(WorkerKey)
			if wb := snapshotWorkerBlocks(wk, v.(*WorkerState)); wb.TotalBlocks > 0 {
				workers = append(workers, wb)
			}
			return true
		})
	}

	sort.Slice(workers, func(i, j int) bool {
		if workers[i].Worker.PodIP != workers[j].Worker.PodIP {
			return workers[i].Worker.PodIP < workers[j].Worker.PodIP
		}
		return workers[i].Worker.RankID < workers[j].Worker.RankID
	})

	returned := 0
	for i := range workers {
		returned += workers[i].TotalBlocks
	}
	return BlockQueryResult{Workers: workers, ReturnedBlocks: returned}, nil
}

func snapshotWorkerBlocks(wk WorkerKey, state *WorkerState) WorkerBlocks {
	state.mu.RLock()
	defer state.mu.RUnlock()
	blocks := make([]BlockDetail, 0, len(state.prefixes))
	for hash, prefix := range state.prefixes {
		blocks = append(blocks, BlockDetail{
			Hash:       hash,
			ParentHash: clonePrefixHash(prefix.ParentHash),
			Media:      sortedMedia(prefix.Media),
			UpdatedAt:  prefix.UpdatedAt,
		})
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i].Hash < blocks[j].Hash })
	return WorkerBlocks{Worker: wk, TotalBlocks: len(blocks), Blocks: blocks}
}
