package kvcache

import (
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

// Applier 是 Layer D 的直接内存提交能力。
type Applier interface {
	ApplyBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error)
	ClearRank(modelName string, worker WorkerKey) (StagedDelta, error)
}

type ScheduleRole = discovery.ScheduleRole

const (
	// ScheduleRoleUnspecified 表示未指定 Worker 角色。
	ScheduleRoleUnspecified = discovery.ScheduleRoleUnspecified
	// ScheduleRolePD 表示 P&D 同机 Worker。
	ScheduleRolePD = discovery.ScheduleRolePD
	// ScheduleRolePrefill 表示 PD 分离场景中的 Prefill Worker。
	ScheduleRolePrefill = discovery.ScheduleRolePrefill
)

// CacheCandidate 是参与 KV Cache 命中查询的候选 Worker。
type CacheCandidate struct {
	// PodIP 是 Worker 所在 Pod 的 IP。
	PodIP string
	// RankID 是 Worker 的 attention data-parallel rank 标识。
	RankID int
}

// CacheMatch 是单个候选 Worker 的 KV Cache 命中结果。
type CacheMatch struct {
	// PodIP 是 Worker 所在 Pod 的 IP。
	PodIP string
	// RankID 是 Worker 的 attention data-parallel rank 标识。
	RankID int
	// MatchedBlocks 是精准命中的 Block 数，取值范围为 [0, len(hashes)]。
	MatchedBlocks int
	// HitRate 是精准命中率，取值范围为 [0, 1]。
	HitRate float64
}

// CacheMatchResult 包含各候选 Worker 的命中结果。
type CacheMatchResult struct {
	// Matches 是各候选 Worker 的命中情况，顺序与输入的 candidates 一致。
	Matches []CacheMatch
}

// PrefixReader 保留 Layer D 查询接口；当前实现固定返回空结果。
type PrefixReader interface {
	MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult
	// MatchPrefixByRole 按角色查询候选 Worker 的 KV Cache 精准命中情况。
	// 返回 ErrModelNotFound 表示按 (ModelName, Role) 未找到任何模型分片。
	MatchPrefixByRole(modelName string, role ScheduleRole, hashes []PrefixHash, candidates []CacheCandidate) (CacheMatchResult, error)
}

// Sink 是 Layer E 对 Layer D 暴露的持久化能力。
//
// 定义在本包是为了避免 kvcache 反向依赖 kvsink 造成的循环导入。
type Sink interface {
	// Flush 同步写入并等待确认。只有它返回 nil，调用方才可以提交 cursor
	// 并推进 Kafka offset。
	Flush(delta StagedDelta) error
}
