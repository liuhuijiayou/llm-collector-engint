// Package events defines the Kafka transport envelope (Layer A) used by Lucario
// consumers. The domain event contract + decoder (原 Layer B) now lives in the
// standalone package pkg/kvevent.
//
// 消息分层：
//
//	Layer A（传输层，本包）：每条 Kafka record value 是 msgpack 编码的
//	  KafkaKVEventMessage，由 collector 原样透传，标识生产实例与序号，并把领域负载
//	  Payload 作为不透明字节携带。
//	领域层（pkg/kvevent）：从 KafkaKVEventMessage.Payload 再解一层 msgpack，得到
//	  SGLang 原生的 KVEventBatch = [ts, events, attn_dp_rank]。
package events

import (
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
)

const (
	// TypeKV 标识 KV 缓存事件处理路由。
	TypeKV = "kv"
	// TypeMetrics 标识引擎指标事件处理路由。当前传输 topic 不产出该类事件，
	// 路由分支预留以保持处理链路结构完整。
	TypeMetrics = "metrics"
)

// Disposition 表示一条消息的处理结论，决定 consumer 是否推进、重试或丢弃。
type Disposition uint8

const (
	// Ack 表示已成功处理，可继续消费后续消息。
	Ack Disposition = iota
	// Retry 表示遇到可能是临时性的失败，应在退避后重试同一条消息。
	Retry
	// Drop 表示遇到不可重试的协议/数据错误，记录后丢弃以避免阻塞分区。
	Drop
)

// Result 是一次 handler 调用的结论，Err 用于日志与可观测，不用于控制流。
type Result struct {
	Disposition Disposition
	Err         error
}

// KafkaKVEventMessage 是 Layer A 传输信封（msgpack 编码），与生产端契约一一对应。
// collector 不解析/修改 Payload，直接透传给 Kafka，由消费端（Lucario）负责解码。
type KafkaKVEventMessage struct {
	// InstanceName —— 推理引擎实例名称（通常为 Pod 名称），标识这条 KV Event 来自哪个引擎实例。
	InstanceName string `msgpack:"instance_name"`
	// Topic —— ZMQ 层订阅的主题过滤器（如 "kv" 或空），注意不是 Kafka topic。
	Topic []byte `msgpack:"topic"`
	// Sequence —— 引擎端单调递增的事件序号，用于消费端检测事件缺口（gap）和重放；合成事件此值为 0。
	Sequence uint64 `msgpack:"sequence"`
	// Payload —— 原始 KV 事件载荷（不透明），SGLang 原生 MsgPack 编码的 KVEventBatch。
	Payload []byte `msgpack:"payload"`
}

// DecodeMessage 从 Kafka record value 解码 Layer A 传输信封。
func DecodeMessage(value []byte) (KafkaKVEventMessage, error) {
	var msg KafkaKVEventMessage
	if err := msgpack.Unmarshal(value, &msg); err != nil {
		return KafkaKVEventMessage{}, fmt.Errorf("decode transport envelope: %w", err)
	}
	return msg, nil
}

// Validate 校验 Layer A 传输层不变量。Payload 的语义由 Layer B 校验，这里不做。
func (m KafkaKVEventMessage) Validate() error {
	if m.InstanceName == "" {
		return fmt.Errorf("transport envelope missing instance_name")
	}
	if len(m.Payload) == 0 {
		return fmt.Errorf("transport envelope has empty payload")
	}
	return nil
}

// RouteOf 依据 Layer A 传输信封的 ZMQ 主题过滤器判别处理路由。
// 传输信封本身不带类型判别字段，Topic 是唯一可用的路由依据：空 Topic 与 "kv"
// 都视为 KV 事件；"metrics" 预留给后续指标事件。未知 Topic 归为 KV，因为该
// Kafka topic 当前只承载 KV 事件，未知值更可能是生产端新增的主题过滤器变体。
func RouteOf(m KafkaKVEventMessage) string {
	switch string(m.Topic) {
	case TypeMetrics:
		return TypeMetrics
	default:
		return TypeKV
	}
}
