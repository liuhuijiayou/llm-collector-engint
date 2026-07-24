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
	TypeKV = "kv"
	// TypeMetrics = "metrics" // metrics 事件暂不处理（见下方注释）
)

type Disposition uint8

const (
	Ack Disposition = iota
	Retry
	Drop
)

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

// ── 以下为旧的 JSON Layer B 契约，Layer A 落地后不再使用；Layer B 真实结构
//    （KVEventBatch + BlockStored / BlockRemoved / AllBlocksCleared）将在后续实现。──
//
// type Envelope struct {
// 	Type    string        `json:"type"`
// 	KV      *KVEvent      `json:"kv,omitempty"`
// 	Metrics *MetricsEvent `json:"metrics,omitempty"`
// }
//
// type KVEvent struct {
// 	Model       string  `json:"model"`
// 	InstanceID  string  `json:"instance_id"`
// 	Kind        string  `json:"kind"`
// 	BlockHashes []int64 `json:"block_hashes"`
// }
//
// metrics 事件暂不处理：
// type MetricsEvent struct {
// 	InstanceID  string             `json:"instance_id"`
// 	TimestampMs int64              `json:"timestamp_ms,omitempty"`
// 	Values      map[string]float64 `json:"values"`
// }
//
// func (e Envelope) Validate() error {
// 	switch e.Type {
// 	case TypeKV:
// 		if e.KV == nil || e.KV.Model == "" || e.KV.InstanceID == "" {
// 			return fmt.Errorf("invalid kv event")
// 		}
// 	case TypeMetrics:
// 		if e.Metrics == nil || e.Metrics.InstanceID == "" {
// 			return fmt.Errorf("invalid metrics event")
// 		}
// 	default:
// 		return fmt.Errorf("unknown event type %q", e.Type)
// 	}
// 	return nil
// }
