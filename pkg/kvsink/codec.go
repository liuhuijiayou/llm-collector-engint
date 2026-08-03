package kvsink

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

const (
	// fieldSeparator 分隔 placement field 的三个组成部分。
	// WorkerKey 与 medium 中禁止出现该字符（协议约定）。
	fieldSeparator = "|"

	// parentField 保存节点的父 hash。
	//
	// 它不会与 placement field 撞名：placement field 形如
	// "{instance}|{rank}|{medium}"，必然包含至少两个分隔符，而元数据字段
	// 不含分隔符。「不含 | 的 field」这一命名空间永久属于元数据。
	parentField = "__parent"

	// metaFieldCount 是每个节点 Hash 中元数据字段的数量。
	//
	// 判断节点是否已无 placement 时必须用 HLEN == metaFieldCount 而不是 0。
	// 新增元数据字段时务必同步更新此常量。
	metaFieldCount = 1
)

// ErrInvalidKeyComponent 表示 key 组成部分含有分隔符，无法安全编码。
var ErrInvalidKeyComponent = fmt.Errorf("kvsink: key component contains separator %q", fieldSeparator)

// keyspace 负责生成带前缀的 Redis key。
type keyspace struct {
	prefix string
}

func newKeyspace(prefix string) keyspace { return keyspace{prefix: prefix} }

// node 返回某个 PrefixHash 的节点 Hash key。
func encodeModelName(modelName string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(modelName))
}

func decodeModelName(encoded string) (string, error) {
	value, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("kvsink: malformed model name %q: %w", encoded, err)
	}
	return string(value), nil
}

func (k keyspace) modelPrefix(modelName string) string {
	return k.prefix + "kv:model:" + encodeModelName(modelName) + ":"
}

func (k keyspace) node(modelName string, hash kvcache.PrefixHash) string {
	return k.modelPrefix(modelName) + "node:" + strconv.FormatInt(int64(hash), 10)
}

// worker 返回某个 worker 的反向索引 Set key。
//
// 该 Set 的首要职责是充当节点的枚举目录：kedis 禁用了全局 SCAN，
// Layer F 只能靠它列出需要加载哪些 node。
func (k keyspace) worker(modelName string, w kvcache.WorkerKey) string {
	return k.modelPrefix(modelName) + "worker:" + w.InstanceName + ":" + strconv.Itoa(w.AttnDPRank)
}

// workers 返回 worker 注册表 Set key，成员是 workerMember 的编码结果。
func (k keyspace) workers(modelName string) string { return k.modelPrefix(modelName) + "workers" }

func (k keyspace) models() string { return k.prefix + "kv:models" }

// cursorWorkers 返回带过期时间的 cursor worker 注册表 ZSet key。
// score 是 cursor 的 Unix 过期秒，成员编码与模型级 workers 注册表相同。
func (k keyspace) cursorWorkers(modelName string) string {
	return k.modelPrefix(modelName) + "cursor-workers"
}

// cursor 返回某个 worker 的 Layer C 游标 key。
func (k keyspace) cursor(modelName string, w kvcache.WorkerKey) string {
	return k.modelPrefix(modelName) + "cursor:" + w.InstanceName + ":" + strconv.Itoa(w.AttnDPRank)
}

// leaderEpoch 返回 leader epoch key，首版仅用于观测。
func (k keyspace) leaderEpoch() string { return k.prefix + "kv:leader:epoch" }

// workerMember 把 WorkerKey 编码成注册表 Set 的成员。
func workerMember(w kvcache.WorkerKey) (string, error) {
	if strings.Contains(w.InstanceName, fieldSeparator) {
		return "", fmt.Errorf("%w: instance %q", ErrInvalidKeyComponent, w.InstanceName)
	}
	return w.InstanceName + fieldSeparator + strconv.Itoa(w.AttnDPRank), nil
}

// parseWorkerMember 是 workerMember 的逆操作。
func parseWorkerMember(member string) (kvcache.WorkerKey, error) {
	index := strings.LastIndex(member, fieldSeparator)
	if index < 0 {
		return kvcache.WorkerKey{}, fmt.Errorf("kvsink: malformed worker member %q", member)
	}
	rank, err := strconv.Atoi(member[index+len(fieldSeparator):])
	if err != nil {
		return kvcache.WorkerKey{}, fmt.Errorf("kvsink: malformed rank in worker member %q: %w", member, err)
	}
	return kvcache.WorkerKey{InstanceName: member[:index], AttnDPRank: rank}, nil
}

// placementField 把 (worker, medium) 编码成节点 Hash 的 field 名。
func placementField(w kvcache.WorkerKey, medium string) (string, error) {
	if strings.Contains(w.InstanceName, fieldSeparator) {
		return "", fmt.Errorf("%w: instance %q", ErrInvalidKeyComponent, w.InstanceName)
	}
	if strings.Contains(medium, fieldSeparator) {
		return "", fmt.Errorf("%w: medium %q", ErrInvalidKeyComponent, medium)
	}
	return w.InstanceName + fieldSeparator + strconv.Itoa(w.AttnDPRank) + fieldSeparator + medium, nil
}

// parsePlacementField 是 placementField 的逆操作。
//
// 用 SplitN 从左侧切三段而非按最后一个分隔符切：instance 已保证不含分隔符，
// 而 medium 理论上也不含，但从左切能让「medium 含分隔符」这类脏数据以错误
// 形式暴露，而不是被静默截断。
func parsePlacementField(field string) (kvcache.WorkerKey, string, error) {
	parts := strings.SplitN(field, fieldSeparator, 3)
	if len(parts) != 3 {
		return kvcache.WorkerKey{}, "", fmt.Errorf("kvsink: malformed placement field %q", field)
	}
	rank, err := strconv.Atoi(parts[1])
	if err != nil {
		return kvcache.WorkerKey{}, "", fmt.Errorf("kvsink: malformed rank in placement field %q: %w", field, err)
	}
	if parts[2] == "" {
		return kvcache.WorkerKey{}, "", fmt.Errorf("kvsink: empty medium in placement field %q", field)
	}
	return kvcache.WorkerKey{InstanceName: parts[0], AttnDPRank: rank}, parts[2], nil
}

// isMetaField 判断 field 是否为元数据而非 placement。
func isMetaField(field string) bool { return !strings.Contains(field, fieldSeparator) }

// encodeParent 把 ParentHash 编码成 __parent 的值。
//
// 根节点必须编码为空串，不能用 "0"：PrefixHash 底层是 int64，0 是合法取值，
// 用 "0" 表示根会让恢复时无法区分「根节点」与「父 hash 恰好是 0」。
// 而 query.go 的链式校验依赖 *node.ParentHash == hashes[i-1]，判错会直接
// 导致查询结果错误。
func encodeParent(parent *kvcache.PrefixHash) string {
	if parent == nil {
		return ""
	}
	return strconv.FormatInt(int64(*parent), 10)
}

// decodeParent 是 encodeParent 的逆操作。空串表示根节点。
func decodeParent(value string) (*kvcache.PrefixHash, error) {
	if value == "" {
		return nil, nil
	}
	raw, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("kvsink: malformed parent %q: %w", value, err)
	}
	hash := kvcache.PrefixHash(raw)
	return &hash, nil
}

// encodeTimestamp 把 placement 的更新时间编码为 Unix 秒。
//
// UpdatedAt 只用于观测、不参与判定，因此选择紧凑表示：10 字节而非 RFC3339
// 的 20 字节，能把单节点触及 Big Key 阈值前可容纳的 placement 数提高约 40%。
func encodeTimestamp(seconds int64) string { return strconv.FormatInt(seconds, 10) }

// decodeTimestamp 解析 Unix 秒。解析失败返回 0 而非错误：时间戳仅供观测，
// 不应因为它损坏而使整个节点无法恢复。
func decodeTimestamp(value string) int64 {
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0
	}
	return seconds
}

// encodeCursor 把 Layer C 游标编码为 "{state}|{sequence}"。
//
// 必须同时持久化 state：只有序号无法区分「healthy，可以接下一条」与
// 「stale，必须等 Clear Barrier」。误判为 healthy 会把不可信事件应用进索引。
func encodeCursor(state string, sequence uint64) string {
	return state + fieldSeparator + strconv.FormatUint(sequence, 10)
}

// decodeCursor 是 encodeCursor 的逆操作。
func decodeCursor(value string) (string, uint64, error) {
	parts := strings.SplitN(value, fieldSeparator, 2)
	if len(parts) != 2 {
		return "", 0, fmt.Errorf("kvsink: malformed cursor %q", value)
	}
	sequence, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("kvsink: malformed cursor sequence %q: %w", value, err)
	}
	return parts[0], sequence, nil
}

// parseNodeHash 从节点 key 中还原 PrefixHash。
func parseNodeHash(prefix, modelName, key string) (kvcache.PrefixHash, error) {
	keyPrefix := newKeyspace(prefix).modelPrefix(modelName) + "node:"
	trimmed := strings.TrimPrefix(key, keyPrefix)
	if trimmed == key {
		return 0, fmt.Errorf("kvsink: key %q is not a node key", key)
	}
	raw, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("kvsink: malformed node key %q: %w", key, err)
	}
	return kvcache.PrefixHash(raw), nil
}
