package kvsink

import "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"

// Keys 暴露 key 布局给 Layer F。
//
// 恢复流程必须与写入流程共用同一份 key 与 field 编码，否则任何一侧的改动
// 都会静默破坏往返一致性。因此这里导出编解码能力，而不是让 kvrecover 复制一遍。
type Keys struct {
	keys keyspace
}

func NewKeys(prefix string) Keys { return Keys{keys: newKeyspace(prefix)} }

// Node 返回某个 PrefixHash 的节点 Hash key。
func (k Keys) Node(modelName string, hash kvcache.PrefixHash) string {
	return k.keys.node(modelName, hash)
}

// Worker 返回某个 worker 的反向索引 Set key。
func (k Keys) Worker(modelName string, w kvcache.WorkerKey) string {
	return k.keys.worker(modelName, w)
}

// Workers 返回 worker 注册表 Set key。
//
// 该注册表是 Layer F 枚举节点的入口：kedis 禁用了全局 SCAN
// （commands.go:192 返回 ErrKedisNotSupport），只能靠它列出所有 worker，
// 再经反向索引拿到全部 hash。
func (k Keys) Workers(modelName string) string { return k.keys.workers(modelName) }

// Models 返回模型注册表 Set key。
func (k Keys) Models() string { return k.keys.models() }

// CursorWorkers 返回带过期时间的 cursor worker 注册表 ZSet key。
func (k Keys) CursorWorkers(modelName string) string { return k.keys.cursorWorkers(modelName) }

// Cursor 返回某个 worker 的 Layer C 游标 key。
func (k Keys) Cursor(modelName string, w kvcache.WorkerKey) string {
	return k.keys.cursor(modelName, w)
}

// EncodeModelName 返回 Redis key 中使用的模型编码。
func EncodeModelName(modelName string) string { return encodeModelName(modelName) }

// DecodeModelName 解析 Redis key 中使用的模型编码。
func DecodeModelName(encoded string) (string, error) { return decodeModelName(encoded) }

// LeaderEpoch 返回 leader epoch key。
func (k Keys) LeaderEpoch() string { return k.keys.leaderEpoch() }

// ParseWorkerMember 解析 worker 注册表的成员。
func ParseWorkerMember(member string) (kvcache.WorkerKey, error) { return parseWorkerMember(member) }

// ParsePlacementField 把节点 Hash 的 field 名解析回 (worker, medium)。
func ParsePlacementField(field string) (kvcache.WorkerKey, string, error) {
	return parsePlacementField(field)
}

// IsMetaField 判断 field 是否为元数据（如 __parent）而非 placement。
func IsMetaField(field string) bool { return isMetaField(field) }

// ParentField 是保存父 hash 的 field 名。
func ParentField() string { return parentField }

// MetaFieldCount 是节点 Hash 中元数据字段的数量。
//
// 判断节点是否已无 placement 时应比较 HLEN 与本值，而不是与 0 比较。
func MetaFieldCount() int { return metaFieldCount }

// DecodeParent 解析 __parent 的值。空串表示根节点。
//
// 根节点与「父 hash 恰好为 0」必须可区分：PrefixHash 底层是 int64，0 是合法
// 取值，而 query.go 的链式校验依赖 *ParentHash == 上一个 hash。
func DecodeParent(value string) (*kvcache.PrefixHash, error) { return decodeParent(value) }

// DecodeTimestamp 解析 placement 的 Unix 秒时间戳。
func DecodeTimestamp(value string) int64 { return decodeTimestamp(value) }

// DecodeCursor 解析 "{state}|{sequence}" 形式的游标值。
func DecodeCursor(value string) (string, uint64, error) { return decodeCursor(value) }
