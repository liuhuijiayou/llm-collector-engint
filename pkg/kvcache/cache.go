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

// validateBatchLocked 对整个 KVEventBatch 做"预检"，只读校验、不修改任何索引。
func (c *Cache) validateBatchLocked(batch kvevent.KVEventBatch) error {
	// proposedParents 用于跟踪本 batch 内每个 PrefixHash 声明的 parent，
	// 以校验同一 batch 内重复出现的 PrefixHash 是否 parent 一致。
	// key: 当前 block 的 hash；value: 该 block 声明的 parent（可能为 nil，表示根节点）。
	proposedParents := make(map[PrefixHash]*PrefixHash)

	for eventIndex, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			// BlockStored 事件必须携带至少一个 hash，否则视为非法事件。
			if len(event.Hashes) == 0 {
				return fmt.Errorf("%w: event[%d] BlockStored has no hashes", ErrInvalidEvent, eventIndex)
			}
			// 存储介质（HBM / DRAM / SSD 等）是 block 的关键属性，不允许为空。
			if event.Medium == "" {
				return fmt.Errorf("%w: event[%d] BlockStored has empty medium", ErrInvalidEvent, eventIndex)
			}

			// event.Parent 是本 event 中第一个 block 的父 hash；
			// 后续 block 的 parent 会在循环中被更新为其前一个 block 的 hash，
			// 从而形成一条"链式前缀"：Hashes[i] 的 parent 是 Hashes[i-1]。
			parent := prefixHashFromInt64(event.Parent)
			for hashIndex, rawHash := range event.Hashes {
				hash := PrefixHash(rawHash)

				// 校验点 1：禁止自引用——一个 block 不能把自己当作 parent，
				// 否则会形成自环，破坏前缀树结构。
				// 由于 parent 在循环中会被更新为前一个 hash，此处同时也隐式禁止了
				// 同一 event 内相邻两个 block hash 相等的情况。
				if parent != nil && hash == *parent {
					return fmt.Errorf("%w: event[%d] hash[%d]=%d references itself as parent",
						ErrInvalidEvent, eventIndex, hashIndex, hash)
				}

				// 校验点 2：与已有 cache 状态的 parent 一致性。
				// 若该 hash 已存在于 cache，则其 ParentHash 必须与本次声明完全一致，
				// 否则说明同一 hash 出现了两条不同的前缀路径，视为冲突。
				if node := c.nodes[hash]; node != nil && !sameParent(node.ParentHash, parent) {
					return &ParentConflictError{
						Hash:           hash,
						ExistingParent: clonePrefixHash(node.ParentHash),
						IncomingParent: clonePrefixHash(parent),
					}
				}

				// 校验点 3：同一 batch 内不同事件（或不同位置）对同一 hash
				// 声明的 parent 必须一致，避免 batch 内部自相矛盾。
				if existing, exists := proposedParents[hash]; exists && !sameParent(existing, parent) {
					return &ParentConflictError{
						Hash:           hash,
						ExistingParent: clonePrefixHash(existing),
						IncomingParent: clonePrefixHash(parent),
					}
				}

				// 记录本 batch 内该 hash 的 parent 声明，供后续事件比对；
				// clonePrefixHash 用于隔离外部修改，避免共享底层引用。
				proposedParents[hash] = clonePrefixHash(parent)

				// 将 parent 前移一位：下一个 block 的 parent 是当前 block 的 hash，
				// 从而串成一条前缀链。
				parent = prefixHashPointer(hash)
			}

		case kvevent.KindBlockRemoved:
			// BlockRemoved 事件同样必须携带至少一个待删除的 hash。
			if len(event.Hashes) == 0 {
				return fmt.Errorf("%w: event[%d] BlockRemoved has no hashes", ErrInvalidEvent, eventIndex)
			}

		case kvevent.KindAllBlocksCleared:
			// AllBlocksCleared 语义特殊（整机/整 rank 清空），
			// 不允许混在普通 batch 中处理，必须通过 ClearRank 专用通道，
			// 以避免与其他事件在同一 batch 内产生歧义。
			return fmt.Errorf("%w: AllBlocksCleared must use ClearRank", ErrInvalidEvent)

		default:
			// 兜底：不支持的事件类型一律拒绝，防止未来新增枚举时被静默忽略。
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
