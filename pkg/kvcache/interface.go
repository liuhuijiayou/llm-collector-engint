package kvcache

import "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"

// Applier 是 Layer D 的提交能力。Service 先通过 Cache.StageBatch /
// StageClearRank 计算 delta，交给 Layer E 持久化成功后，才调用这里的方法修改
// 正式内存；最后再提交 Layer C cursor。
type Applier interface {
	ApplyBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error)
	ClearRank(modelName string, worker WorkerKey) (StagedDelta, error)
}

// PrefixReader 是 Layer D 的最长连续前缀查询能力。
type PrefixReader interface {
	MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult
}

// Sink 是 Layer E 对 Layer D 暴露的持久化能力。
//
// 定义在本包是为了避免 kvcache 反向依赖 kvsink 造成的循环导入。
type Sink interface {
	// Flush 同步写入并等待确认。只有它返回 nil，调用方才可以提交 cursor
	// 并推进 Kafka offset。
	Flush(delta StagedDelta) error
}
