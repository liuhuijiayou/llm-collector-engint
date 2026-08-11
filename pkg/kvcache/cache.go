package kvcache

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

var (
	// ErrInvalidEvent 表示事件违反 Layer D 的领域约束，重试同一消息不会恢复。
	ErrInvalidEvent = errors.New("invalid kv cache event")
)

// Cache 是 Layer D 的线程安全内存 PrefixHash 索引。
type Cache struct {
	models sync.Map // map[ModelKey]*ModelCache
	now    func() time.Time
}

// ModelCache 保存一个 (ModelName, Role) 下的 Worker 私有索引。
// lifecycleMu 只隔离启动 Restore 与在线操作；workers 使用 sync.Map 允许不同
// Worker 并行创建和访问，WorkerState.mu 负责单 Worker 的读写一致性。
type ModelCache struct {
	lifecycleMu sync.RWMutex
	workers     sync.Map // map[WorkerKey]*WorkerState
}

// WorkerState 是单个 worker/rank 的权威 KV 状态。Instance Actor 保证生产路径
// 单写；RWMutex 仍用于保护直接调用、查询和快照等并发读写入口。
type WorkerState struct {
	mu             sync.RWMutex
	prefixes       map[PrefixHash]*WorkerPrefix
	lastAccessNano atomic.Int64
}

// touch 把 Worker 的最近访问时间刷新为 now。
func (s *WorkerState) touch(now time.Time) {
	s.lastAccessNano.Store(now.UnixNano())
}

// lastAccess 返回 Worker 的最近访问时间；从未访问时返回零值。
func (s *WorkerState) lastAccess() time.Time {
	nano := s.lastAccessNano.Load()
	if nano == 0 {
		return time.Time{}
	}
	return time.Unix(0, nano)
}

// WorkerPrefix 保存某个 Worker 对一个累计 PrefixHash 的元信息和介质副本。
// ParentHash 只要求在同一 Worker 内一致，不再形成模型级共享约束。
type WorkerPrefix struct {
	ParentHash *PrefixHash
	UpdatedAt  time.Time
	Media      map[string]struct{}
}

func NewCache() *Cache {
	return &Cache{now: time.Now}
}

func newModelCache() *ModelCache { return &ModelCache{} }

func newWorkerState() *WorkerState {
	return &WorkerState{prefixes: make(map[PrefixHash]*WorkerPrefix)}
}

func (c *ModelCache) getOrCreateWorker(worker WorkerKey) *WorkerState {
	// 热路径：Worker 几乎总是已存在，先 Load 避免每次都构造候选对象。
	if existing, ok := c.workers.Load(worker); ok {
		return existing.(*WorkerState)
	}
	created := newWorkerState()
	actual, _ := c.workers.LoadOrStore(worker, created)
	return actual.(*WorkerState)
}

func (c *ModelCache) findWorker(worker WorkerKey) (*WorkerState, bool) {
	value, ok := c.workers.Load(worker)
	if !ok {
		return nil, false
	}
	return value.(*WorkerState), true
}

func (c *Cache) findModel(key ModelKey) (*ModelCache, bool) {
	value, ok := c.models.Load(key)
	if !ok {
		return nil, false
	}
	return value.(*ModelCache), true
}

func (c *Cache) getOrCreateModel(key ModelKey) *ModelCache {
	// 热路径：Model 几乎总是已存在，先 Load 避免每次都构造候选对象。
	if existing, ok := c.models.Load(key); ok {
		return existing.(*ModelCache)
	}
	created := newModelCache()
	actual, _ := c.models.LoadOrStore(key, created)
	return actual.(*ModelCache)
}

// Empty 报告所有模型索引是否都为空，供启动恢复在回填前做最终防线检查。
func (c *Cache) Empty() bool {
	empty := true
	c.models.Range(func(_, value any) bool {
		model := value.(*ModelCache)
		model.lifecycleMu.RLock()
		modelEmpty := model.emptyUnlocked()
		model.lifecycleMu.RUnlock()
		if !modelEmpty {
			empty = false
			return false
		}
		return true
	})
	return empty
}

// ApplyBatch 原子应用一个可信、有序的 KVEventBatch，并返回本次净变更。
func (c *Cache) ApplyBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error) {
	if err := validateModelName(modelName); err != nil {
		return StagedDelta{}, err
	}
	key := ModelKey{ModelName: modelName, Role: ScheduleRoleUnspecified}
	model := c.getOrCreateModel(key)
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()
	state := model.getOrCreateWorker(worker)
	state.mu.Lock()
	defer state.mu.Unlock()

	if err := state.validateBatchLocked(batch); err != nil {
		return StagedDelta{}, err
	}
	touched := touchedHashes(batch)
	before := state.clonePrefixesLocked(touched)
	state.applyBatchLocked(worker, batch, c.now(), nil)
	return buildWorkerNetDelta(modelName, worker, before, state.prefixes, touched), nil
}

// applyBatchDirectLocked 在调用方持有 model.lifecycleMu 读锁和 WorkerState 写锁时，
// 将完整 batch 应用到 Worker 私有状态。所有可能失败的校验都在修改前完成。
func (c *Cache) applyBatchDirectLocked(worker WorkerKey, batch kvevent.KVEventBatch, state *WorkerState) error {
	if err := state.validateBatchLocked(batch); err != nil {
		return err
	}
	state.applyBatchLocked(worker, batch, c.now(), nil)
	return nil
}

// ClearRank 幂等清空当前 worker/rank 的全部 placement。
func (c *Cache) ClearRank(modelName string, worker WorkerKey) (StagedDelta, error) {
	if err := validateModelName(modelName); err != nil {
		return StagedDelta{}, err
	}
	key := ModelKey{ModelName: modelName, Role: ScheduleRoleUnspecified}
	model, ok := c.findModel(key)
	if !ok {
		delta := newStagedDelta(modelName, worker)
		delta.Cleared = true
		return delta, nil
	}
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()
	state, ok := model.findWorker(worker)
	if !ok {
		delta := newStagedDelta(modelName, worker)
		delta.Cleared = true
		return delta, nil
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.clearLocked(modelName, worker), nil
}

// clearLocked 幂等清空当前 worker/rank 的全部 placement，并构造 StagedDelta 供
// 需要差异的调用方使用。Clear 热路径（handleClearBarrier）不构造 Delta，直接
// clear(prefixes)（见 service.go）。
//
// Clear 不刷新 lastAccess —— LRU 活跃信号仅由 RPC 查询 (longestPrefixMatch)
// 更新，写入/Clear 路径不干扰淘汰序。
func (s *WorkerState) clearLocked(modelName string, worker WorkerKey) StagedDelta {
	delta := newStagedDelta(modelName, worker)
	delta.Cleared = true
	hashes := make([]PrefixHash, 0, len(s.prefixes))
	for hash := range s.prefixes {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
	for _, hash := range hashes {
		prefix := s.prefixes[hash]
		media := sortedMedia(prefix.Media)
		delta.addDrop(hash, media, false)
	}
	clear(s.prefixes)
	return delta
}

func (s *WorkerState) validateBatchLocked(batch kvevent.KVEventBatch) error {
	// proposedParent 用值类型记录 batch 内已提议的 parent，避免每个 Hash 都
	// clonePrefixHash 出一个临时 *PrefixHash；hasParent=false 表示根块。
	proposedParents := make(map[PrefixHash]proposedParent)
	for eventIndex, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			if len(event.Hashes) == 0 {
				return fmt.Errorf("%w: event[%d] BlockStored has no hashes", ErrInvalidEvent, eventIndex)
			}
			if event.Medium == "" {
				return fmt.Errorf("%w: event[%d] BlockStored has empty medium", ErrInvalidEvent, eventIndex)
			}
			var parentHash PrefixHash
			hasParent := event.Parent != nil
			if hasParent {
				parentHash = PrefixHash(*event.Parent)
			}
			for hashIndex, rawHash := range event.Hashes {
				hash := PrefixHash(rawHash)
				if hasParent && hash == parentHash {
					return fmt.Errorf("%w: event[%d] hash[%d]=%d references itself as parent", ErrInvalidEvent, eventIndex, hashIndex, hash)
				}
				if prefix := s.prefixes[hash]; prefix != nil && !sameParentScalar(prefix.ParentHash, parentHash, hasParent) {
					return &ParentConflictError{Hash: hash, ExistingParent: clonePrefixHash(prefix.ParentHash), IncomingParent: clonePrefixHashScalar(parentHash, hasParent)}
				}
				if existing, exists := proposedParents[hash]; exists && !sameParentValue(existing, proposedParent{parent: parentHash, hasParent: hasParent}) {
					return &ParentConflictError{Hash: hash, ExistingParent: clonePrefixHashScalar(existing.parent, existing.hasParent), IncomingParent: clonePrefixHashScalar(parentHash, hasParent)}
				}
				proposedParents[hash] = proposedParent{parent: parentHash, hasParent: hasParent}
				// 链式 parent：下一个 hash 的 parent 是当前 hash。
				parentHash = hash
				hasParent = true
			}
		case kvevent.KindBlockRemoved:
			if len(event.Hashes) == 0 {
				return fmt.Errorf("%w: event[%d] BlockRemoved has no hashes", ErrInvalidEvent, eventIndex)
			}
		case kvevent.KindAllBlocksCleared:
			return fmt.Errorf("%w: AllBlocksCleared must use ClearRank", ErrInvalidEvent)
		default:
			return fmt.Errorf("%w: unsupported event kind %q", ErrInvalidEvent, event.Kind)
		}
	}
	return nil
}

func (s *WorkerState) applyBatchLocked(worker WorkerKey, batch kvevent.KVEventBatch, updatedAt time.Time, delta *StagedDelta) {
	for _, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			s.applyStoreLocked(worker, event, updatedAt, delta)
		case kvevent.KindBlockRemoved:
			s.applyRemoveLocked(event.Hashes, delta)
		}
	}
}

func (s *WorkerState) applyStoreLocked(worker WorkerKey, event kvevent.KVEvent, updatedAt time.Time, delta *StagedDelta) {
	// 标量 parent + hasParent 标志：避免在循环里反复 clonePrefixHash / prefixHashPointer。
	// 仅在创建新 WorkerPrefix 且有 parent 时，才为长期状态分配一个稳定的 *PrefixHash。
	var parentHash PrefixHash
	hasParent := event.Parent != nil
	if hasParent {
		parentHash = PrefixHash(*event.Parent)
	}
	for _, rawHash := range event.Hashes {
		hash := PrefixHash(rawHash)
		prefix := s.prefixes[hash]
		if prefix == nil {
			var parentPtr *PrefixHash
			if hasParent {
				p := parentHash // 复制到堆，由 WorkerPrefix.ParentHash 独占
				parentPtr = &p
			}
			prefix = &WorkerPrefix{ParentHash: parentPtr, Media: make(map[string]struct{})}
			s.prefixes[hash] = prefix
		}
		prefix.Media[event.Medium] = struct{}{}
		prefix.UpdatedAt = updatedAt
		if delta != nil {
			delta.addPut(hash, prefix.ParentHash, event.Medium, updatedAt)
		}
		// 链式 parent：下一个 hash 的 parent 是当前 hash。
		parentHash = hash
		hasParent = true
	}
}

func (s *WorkerState) applyRemoveLocked(rawHashes []int64, delta *StagedDelta) {
	for _, rawHash := range rawHashes {
		hash := PrefixHash(rawHash)
		prefix := s.prefixes[hash]
		if prefix == nil {
			continue
		}
		delete(s.prefixes, hash)
		// sortedMedia 仅在需要构造 Delta 时执行；热路径（delta=nil）跳过排序和切片分配。
		if delta != nil {
			media := sortedMedia(prefix.Media)
			delta.addDrop(hash, media, true)
		}
	}
}

func (s *WorkerState) clonePrefixesLocked(hashes map[PrefixHash]struct{}) map[PrefixHash]*WorkerPrefix {
	result := make(map[PrefixHash]*WorkerPrefix, len(hashes))
	for hash := range hashes {
		if prefix := s.prefixes[hash]; prefix != nil {
			result[hash] = cloneWorkerPrefix(prefix)
		}
	}
	return result
}

func cloneWorkerPrefix(prefix *WorkerPrefix) *WorkerPrefix {
	media := make(map[string]struct{}, len(prefix.Media))
	for medium := range prefix.Media {
		media[medium] = struct{}{}
	}
	return &WorkerPrefix{ParentHash: clonePrefixHash(prefix.ParentHash), UpdatedAt: prefix.UpdatedAt, Media: media}
}

func buildWorkerNetDelta(modelName string, worker WorkerKey, before, after map[PrefixHash]*WorkerPrefix, touched map[PrefixHash]struct{}) StagedDelta {
	delta := newStagedDelta(modelName, worker)
	hashes := make([]PrefixHash, 0, len(touched))
	for hash := range touched {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
	for _, hash := range hashes {
		beforePrefix := before[hash]
		afterPrefix := after[hash]
		beforeMedia := workerPrefixMedia(beforePrefix)
		afterMedia := workerPrefixMedia(afterPrefix)
		dropped := make([]string, 0, len(beforeMedia))
		for medium := range beforeMedia {
			if _, exists := afterMedia[medium]; !exists {
				dropped = append(dropped, medium)
			}
		}
		sort.Strings(dropped)
		delta.addDrop(hash, dropped, false)
		media := sortedMedia(afterMedia)
		for _, medium := range media {
			if beforePrefix != nil && afterPrefix != nil &&
				beforePrefix.UpdatedAt.Equal(afterPrefix.UpdatedAt) {
				if _, existed := beforeMedia[medium]; existed {
					continue
				}
			}
			delta.addPut(hash, afterPrefix.ParentHash, medium, afterPrefix.UpdatedAt)
		}
	}
	return delta
}

func workerPrefixMedia(prefix *WorkerPrefix) map[string]struct{} {
	if prefix == nil {
		return map[string]struct{}{}
	}
	return prefix.Media
}

func sortedMedia(mediaSet map[string]struct{}) []string {
	media := make([]string, 0, len(mediaSet))
	for medium := range mediaSet {
		media = append(media, medium)
	}
	sort.Strings(media)
	return media
}

func touchedHashes(batch kvevent.KVEventBatch) map[PrefixHash]struct{} {
	touched := make(map[PrefixHash]struct{})
	for _, event := range batch.Events {
		for _, rawHash := range event.Hashes {
			touched[PrefixHash(rawHash)] = struct{}{}
		}
	}
	return touched
}

func prefixHashFromInt64(value *int64) *PrefixHash {
	if value == nil {
		return nil
	}
	return prefixHashPointer(PrefixHash(*value))
}

func prefixHashPointer(value PrefixHash) *PrefixHash {
	copy := value
	return &copy
}

func sameParent(left, right *PrefixHash) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

// proposedParent 用值类型记录 batch 内已提议的 parent，避免每个 Hash 都
// clonePrefixHash 出一个临时 *PrefixHash。hasParent=false 表示根块。
type proposedParent struct {
	parent    PrefixHash
	hasParent bool
}

// sameParentScalar 比较 WorkerPrefix 中已有的 *PrefixHash（可能为 nil）与标量 parent。
func sameParentScalar(existing *PrefixHash, newHash PrefixHash, newHasParent bool) bool {
	if existing == nil {
		return !newHasParent
	}
	return newHasParent && *existing == newHash
}

// sameParentValue 比较两个 proposedParent 值是否表示同一个 parent。
func sameParentValue(a, b proposedParent) bool {
	if a.hasParent != b.hasParent {
		return false
	}
	return !a.hasParent || a.parent == b.parent
}

// clonePrefixHashScalar 从标量 parent 构造 *PrefixHash；hasParent=false 时返回 nil。
// 仅在错误路径（ParentConflictError）使用，不影响热路径。
func clonePrefixHashScalar(hash PrefixHash, hasParent bool) *PrefixHash {
	if !hasParent {
		return nil
	}
	h := hash
	return &h
}
