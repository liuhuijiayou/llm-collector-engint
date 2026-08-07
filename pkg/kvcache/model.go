package kvcache

import (
	"errors"
	"fmt"
	"time"
)

// PrefixHash 是从根或已有 Parent 到当前 block 的累计前缀 Hash。
// 它对应 BlockStored.hashes 中的元素，也由请求侧使用相同算法生成。
type PrefixHash int64

// WorkerKey 标识一个独立的 KV Cache worker/rank。
//
// PodIP 是 Worker 所在 Pod 的 IP，来自 Kafka 消息的 InstanceName 字段（由
// collector 按 cluster_name + pod_uid 规范化生成）。
// RankID 是该实例上的 attention data-parallel rank，来自 SGLang payload 中的
// attn_dp_rank，与 gRPC 协议的 rank_id 字段一致。
type WorkerKey struct {
	PodIP  string
	RankID int
}

// ModelKey 是 Layer D 内存索引的分片键。同一个模型名称下的 PD-colocated 与
// Prefill 两种 Worker 角色的 PrefixHash 索引相互独立，因此缓存以 (ModelName, Role)
// 二元组进行分片。
type ModelKey struct {
	ModelName string
	Role      ScheduleRole
}

// PlacementKey 标识一个 worker 在特定存储介质上的 placement。
type PlacementKey struct {
	Worker WorkerKey
	Medium string
}

// Placement 表示某个累计前缀当前存在于哪个 worker/rank/medium。
type Placement struct {
	Key       PlacementKey
	UpdatedAt time.Time
}

// PrefixNode 保存一个累计前缀的直接父节点和全部 placements。
type PrefixNode struct {
	Hash       PrefixHash
	ParentHash *PrefixHash
	Placements map[PlacementKey]Placement
}

// WorkerPrefixMatch 是某个 worker 对请求前缀的最长连续匹配结果。
type WorkerPrefixMatch struct {
	Worker        WorkerKey
	MatchedBlocks int
	// Media 是最后一个成功匹配节点上该 worker 的可用 medium 副本。
	Media []string
}

// PrefixMatchResult 包含所有至少匹配第一个 block 的 worker。
type PrefixMatchResult struct {
	Matches []WorkerPrefixMatch
}

// ErrParentConflict 表示同一个 PrefixHash 被声明为不同父节点。
var ErrParentConflict = errors.New("prefix hash parent conflict")

// ErrInvalidModelName 表示调用方没有提供可用的模型名称。
var ErrInvalidModelName = errors.New("invalid model name")

// ErrModelNotFound 表示按 (ModelName, Role) 查询时模型索引不存在。常见于
// Lucario 尚未从 Kafka 收到该模型的任何 KV 事件，或对应角色分片尚未建立。
var ErrModelNotFound = errors.New("model not found")

func validateModelName(modelName string) error {
	if modelName == "" {
		return ErrInvalidModelName
	}
	return nil
}

// InstanceLabel 是 Kubernetes Pod 上标记 Worker 角色的标签键。
const InstanceLabel = "wanqing.inference.instance/role"

const (
	// PrefillInstance 标记 PD 分离场景中的 Prefill Worker。
	PrefillInstance = "prefill"
	// DecodeInstance 标记 PD 分离场景中的 Decode Worker。
	DecodeInstance = "decode"
)

// ScheduleRoleFromInstance 根据 Pod 上的 InstanceLabel 推断 Worker 的调度角色。
//
// 判断标准与上层一致：标签值为 prefill → ScheduleRolePrefill；
// 标签值为 decode 或其他非空值 → ScheduleRolePD（P&D 同机）；
// 标签缺失时回退到 ScheduleRoleUnspecified，由调用方决定是否接受。
func ScheduleRoleFromInstance(labels map[string]string) ScheduleRole {
	switch labels[InstanceLabel] {
	case PrefillInstance:
		return ScheduleRolePrefill
	case DecodeInstance:
		return ScheduleRolePD
	case "":
		return ScheduleRoleUnspecified
	default:
		// 既非 prefill 也非 decode 的标签视为 P&D 同机 Worker。
		return ScheduleRolePD
	}
}

// ParentConflictError 携带冲突节点及父节点，属于不可重试的数据错误。
type ParentConflictError struct {
	Hash           PrefixHash
	ExistingParent *PrefixHash
	IncomingParent *PrefixHash
}

func (e *ParentConflictError) Error() string {
	return fmt.Sprintf("%v: hash=%d existing_parent=%s incoming_parent=%s",
		ErrParentConflict, e.Hash, formatParent(e.ExistingParent), formatParent(e.IncomingParent))
}

func (e *ParentConflictError) Unwrap() error { return ErrParentConflict }

func formatParent(parent *PrefixHash) string {
	if parent == nil {
		return "nil"
	}
	return fmt.Sprintf("%d", *parent)
}

func clonePrefixHash(hash *PrefixHash) *PrefixHash {
	if hash == nil {
		return nil
	}
	copy := *hash
	return &copy
}
