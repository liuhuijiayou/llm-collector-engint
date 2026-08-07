package kvcache

import "time"

// StagedDelta 描述一次 ApplyBatch / ClearRank 对内存账本的净变更。
//
// 它是纯值型结构：所有字段在当前 WorkerState 写锁内构造完成，不与 Cache
// 内部状态共享任何可变指针。这样 Layer E 可以在锁外安全消费，无需再次加锁。
//
// Layer E 依赖它做到「不回查 Redis 就能生成删除命令」：Drops 精确记录了被
// 删除的 (hash, medium)，因此 ClearRank 不需要 SMEMBERS 整个 worker 集合，
// 也就不需要 Lua 脚本。
type StagedDelta struct {
	// ModelName 是本次变更所属的模型命名空间。
	ModelName string
	// Worker 是本次变更归属的 worker/rank。
	Worker WorkerKey
	// Puts 是新增或刷新的 placement。
	Puts []PlacementPut
	// Drops 是被删除的 placement，按 PrefixHash 聚合。
	Drops []PlacementDrop
	// Cleared 为 true 表示这是一次 ClearRank，Layer E 需要额外删除该 worker
	// 的反向索引与注册表成员。
	Cleared bool
	// SeqHi 是本 delta 对应的引擎序号高水位。
	//
	// 与 Layer C 的 cursor 保持 uint64，避免持久化时来回转换有符号类型。
	SeqHi uint64
	// CursorState 是本 delta 落地后该流的 Layer C 可信状态。
	//
	// 恢复时必须同时拿回 state 与 SeqHi：只有 seq 无法区分「healthy，可以接
	// 下一条」和「stale，必须等 Clear Barrier」，误判为 healthy 会把不可信
	// 事件应用进索引。
	CursorState string
}

// PlacementPut 描述某个 worker/medium 在某个 PrefixHash 上的一次上架。
type PlacementPut struct {
	Hash PrefixHash
	// ParentHash 为 nil 表示根前缀节点。
	//
	// 注意：PrefixHash 底层是 int64，0 是合法取值，因此持久化时必须用「空值」
	// 而不是 0 来表达根节点，否则恢复后无法与「父节点恰好是 0」区分。
	ParentHash *PrefixHash
	Medium     string
	UpdatedAt  time.Time
}

// PlacementDrop 描述某个 worker 在某个 PrefixHash 上被删除的全部 medium。
type PlacementDrop struct {
	Hash PrefixHash
	// Media 是本次被删除的 medium 列表。
	Media []string
	// NodeRemoved 在 Worker 私有索引中保守保持 false：本地状态无法在不扫描
	// 其他 Worker 的情况下判断模型级同 Hash 是否仍有 placement。该字段只供
	// 旧 Layer E 兼容消费；周期性 FullSnapshot 不依赖它。
	NodeRemoved bool
}

// newStagedDelta 构造一个归属指定 worker 的空 delta。
func newStagedDelta(modelName string, worker WorkerKey) StagedDelta {
	return StagedDelta{ModelName: modelName, Worker: worker}
}

// addPut 记录一次 placement 上架。
func (d *StagedDelta) addPut(hash PrefixHash, parent *PrefixHash, medium string, updatedAt time.Time) {
	d.Puts = append(d.Puts, PlacementPut{
		Hash:       hash,
		ParentHash: clonePrefixHash(parent),
		Medium:     medium,
		UpdatedAt:  updatedAt,
	})
}

// addDrop 记录一次 placement 下架。media 为空表示目标本来就不存在，无需记录。
func (d *StagedDelta) addDrop(hash PrefixHash, media []string, nodeRemoved bool) {
	if len(media) == 0 {
		return
	}
	d.Drops = append(d.Drops, PlacementDrop{Hash: hash, Media: media, NodeRemoved: nodeRemoved})
}
