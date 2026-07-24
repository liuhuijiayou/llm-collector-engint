// Package kvevent defines the KV cache event domain contract shared between the
// SGLang inference engine (producer) and Lucario (consumer), plus the codec that
// decodes the engine's native msgpack wire format into these structured types.
//
// 这是「领域契约层」（原 Layer B）：既不关心 Kafka 传输细节（那是 consumer 域的
// KafkaKVEventMessage 传输信封），也不做业务处理（那是 kvcache handler）。它只负责
// 定义 KV 事件的数据模型（schema.go）并把 wire format 翻译成模型（codec.go）。
//
// 该包不依赖 consumer，可被 consumer、kvcache、以及未来的重放/gap 检测模块共同依赖。
package kvevent

// EventKind 标识 KV 事件类型，取值即 tagged array 的首元素 tag。
type EventKind string

const (
	KindBlockStored      EventKind = "BlockStored"
	KindBlockRemoved     EventKind = "BlockRemoved"
	KindAllBlocksCleared EventKind = "AllBlocksCleared"
)

// KVEventBatch 是领域事件的外层容器，对应 SGLang 原生 msgpack 数组
// [ts, events, attn_dp_rank]。
type KVEventBatch struct {
	Ts         float64
	Events     []KVEvent
	AttnDpRank int
}

// KVEvent 用「统一结构 + Kind 标签」表达异构事件集合：Kind 决定哪些字段有效。
// 之所以不用 interface/oneof，是为了让 handler 侧分发和后续扩展更直观。
type KVEvent struct {
	Kind EventKind

	// Hashes —— BlockStored / BlockRemoved 共用（合成器每条事件放一个或多个 hash）。
	Hashes []int64
	// Medium —— 存储介质（如 "GPU"），BlockStored / BlockRemoved 有效。
	Medium string

	// 以下仅 BlockStored 有效。
	Parent    *int64   // 父块 hash，根块为 nil
	TokenIDs  []uint32 // 该块覆盖的 token id
	BlockSize int      // 块大小
	LoraID    *int64   // LoRA adapter id，可空
}
