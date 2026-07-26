package kvcache

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

var (
	// ErrInvalidEvent 表示事件违反 Layer D 的领域约束，重试同一消息不会恢复。
	ErrInvalidEvent = errors.New("invalid kv cache event")
)

// Cache 是 Layer D 首版的线程安全内存 PrefixHash 索引。
type Cache struct {
	mu sync.RWMutex

	nodes        map[PrefixHash]*PrefixNode
	workerHashes map[WorkerKey]map[PrefixHash]struct{}
	now          func() time.Time
}

func NewCache() *Cache {
	return &Cache{
		nodes:        make(map[PrefixHash]*PrefixNode),
		workerHashes: make(map[WorkerKey]map[PrefixHash]struct{}),
		now:          time.Now,
	}
}

// ApplyBatch 原子应用一个可信、有序的 KVEventBatch。
// 它先校验完整 batch，再按原始事件顺序修改正向和反向索引。
func (c *Cache) ApplyBatch(worker WorkerKey, batch kvevent.KVEventBatch) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.validateBatchLocked(batch); err != nil {
		return err
	}

	updatedAt := c.now()
	for _, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			c.applyStoreLocked(worker, event, updatedAt)
		case kvevent.KindBlockRemoved:
			c.applyRemoveLocked(worker, event.Hashes)
		default:
			return fmt.Errorf("%w: unsupported event kind %q", ErrInvalidEvent, event.Kind)
		}
	}
	return nil
}

// ClearRank 幂等删除当前 worker/rank 的全部 medium placement。
func (c *Cache) ClearRank(worker WorkerKey) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	hashes := c.workerHashes[worker]
	for hash := range hashes {
		c.removeWorkerPlacementsLocked(worker, hash)
	}
	delete(c.workerHashes, worker)
	return nil
}

// validateBatchLocked 验证完整 batch，不修改索引。调用方必须持有写锁。
func (c *Cache) validateBatchLocked(batch kvevent.KVEventBatch) error {
	// proposedParents 同时校验同一 batch 内重复出现的 PrefixHash。
	proposedParents := make(map[PrefixHash]*PrefixHash)

	for eventIndex, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			if len(event.Hashes) == 0 {
				return fmt.Errorf("%w: event[%d] BlockStored has no hashes", ErrInvalidEvent, eventIndex)
			}
			if event.Medium == "" {
				return fmt.Errorf("%w: event[%d] BlockStored has empty medium", ErrInvalidEvent, eventIndex)
			}

			parent := prefixHashFromInt64(event.Parent)
			for hashIndex, rawHash := range event.Hashes {
				hash := PrefixHash(rawHash)
				if parent != nil && hash == *parent {
					return fmt.Errorf("%w: event[%d] hash[%d]=%d references itself as parent",
						ErrInvalidEvent, eventIndex, hashIndex, hash)
				}
				if node := c.nodes[hash]; node != nil && !sameParent(node.ParentHash, parent) {
					return &ParentConflictError{
						Hash:           hash,
						ExistingParent: clonePrefixHash(node.ParentHash),
						IncomingParent: clonePrefixHash(parent),
					}
				}
				if existing, exists := proposedParents[hash]; exists && !sameParent(existing, parent) {
					return &ParentConflictError{
						Hash:           hash,
						ExistingParent: clonePrefixHash(existing),
						IncomingParent: clonePrefixHash(parent),
					}
				}
				proposedParents[hash] = clonePrefixHash(parent)
				parent = prefixHashPointer(hash)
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

func (c *Cache) applyStoreLocked(worker WorkerKey, event kvevent.KVEvent, updatedAt time.Time) {
	parent := prefixHashFromInt64(event.Parent)
	if c.workerHashes[worker] == nil {
		c.workerHashes[worker] = make(map[PrefixHash]struct{})
	}

	for _, rawHash := range event.Hashes {
		hash := PrefixHash(rawHash)
		node := c.nodes[hash]
		if node == nil {
			node = &PrefixNode{
				Hash:       hash,
				ParentHash: clonePrefixHash(parent),
				Placements: make(map[PlacementKey]Placement),
			}
			c.nodes[hash] = node
		}

		placementKey := PlacementKey{Worker: worker, Medium: event.Medium}
		node.Placements[placementKey] = Placement{Key: placementKey, UpdatedAt: updatedAt}
		c.workerHashes[worker][hash] = struct{}{}
		parent = prefixHashPointer(hash)
	}
}

func (c *Cache) applyRemoveLocked(worker WorkerKey, rawHashes []int64) {
	for _, rawHash := range rawHashes {
		c.removeWorkerPlacementsLocked(worker, PrefixHash(rawHash))
	}
	if len(c.workerHashes[worker]) == 0 {
		delete(c.workerHashes, worker)
	}
}

func (c *Cache) removeWorkerPlacementsLocked(worker WorkerKey, hash PrefixHash) {
	node := c.nodes[hash]
	if node == nil {
		delete(c.workerHashes[worker], hash)
		return
	}

	for key := range node.Placements {
		if key.Worker == worker {
			delete(node.Placements, key)
		}
	}
	delete(c.workerHashes[worker], hash)
	if len(node.Placements) == 0 {
		delete(c.nodes, hash)
	}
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
