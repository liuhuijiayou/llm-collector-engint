// Package events defines the Kafka event contracts used by Lucario consumers.
//
// 消息分层：
//
//	Layer A（传输层，本包）：collector 当前写入带 type/event 的 typed envelope；
//	  历史消息可能是扁平 KafkaKVEventMessage。本包兼容两种格式并保留原始 event，
//	  由 Consumer 按 type 解码成对应的消息类型。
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
	// TypeEngineMetrics 是 collector typed envelope 中的引擎指标类型。
	TypeEngineMetrics = "engine_metrics"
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
	// ClusterName and PodUID identify engine_metrics producers. KV messages
	// continue to use InstanceName for their existing domain pipeline.
	ClusterName string `msgpack:"cluster_name"`
	PodUID      string `msgpack:"pod_uid"`
	// Topic —— ZMQ 层订阅的主题过滤器（如 "kv" 或空），注意不是 Kafka topic。
	Topic []byte `msgpack:"topic"`
	// Sequence —— 引擎端单调递增的事件序号，用于消费端检测事件缺口（gap）和重放；合成事件此值为 0。
	Sequence uint64 `msgpack:"sequence"`
	// Payload —— 原始 KV 事件载荷（不透明），SGLang 原生 MsgPack 编码的 KVEventBatch。
	Payload []byte `msgpack:"payload"`
}

// KafkaEventEnvelope is the collector's outer Kafka message. Event remains raw
// until Consumer selects the concrete message type.
type KafkaEventEnvelope struct {
	Type  string             `msgpack:"type"`
	Event msgpack.RawMessage `msgpack:"event"`
}

type MetricSample struct {
	Value     float64           `msgpack:"value" json:"value"`
	Labels    map[string]string `msgpack:"labels" json:"labels"`
	Timestamp *int64            `msgpack:"timestamp,omitempty" json:"timestamp,omitempty"`
}

type MetricFamily struct {
	Type    string         `msgpack:"type" json:"type"`
	Samples []MetricSample `msgpack:"samples" json:"samples"`
}

type KafkaEngineMetricsEventMessage struct {
	ClusterName string                  `msgpack:"cluster_name"`
	PodUID      string                  `msgpack:"pod_uid"`
	ObservedAt  string                  `msgpack:"observed_at"`
	Status      string                  `msgpack:"status"`
	Metrics     map[string]MetricFamily `msgpack:"metrics"`
}

func (e KafkaEngineMetricsEventMessage) Validate() error {
	if e.ClusterName == "" || e.PodUID == "" || e.ObservedAt == "" {
		return fmt.Errorf("invalid engine metrics event")
	}
	return nil
}

// DecodeMessage decodes the outer Kafka envelope and normalizes legacy flat KV
// messages without decoding one event type as another.
func DecodeMessage(value []byte) (KafkaEventEnvelope, error) {
	var envelope KafkaEventEnvelope
	if err := msgpack.Unmarshal(value, &envelope); err != nil {
		return KafkaEventEnvelope{}, fmt.Errorf("decode transport envelope: %w", err)
	}
	if envelope.Type != "" || len(envelope.Event) > 0 {
		if envelope.Type == "" {
			return KafkaEventEnvelope{}, fmt.Errorf("typed transport envelope missing type")
		}
		if len(envelope.Event) == 0 {
			return KafkaEventEnvelope{}, fmt.Errorf("typed transport envelope missing event")
		}
		switch envelope.Type {
		case TypeKV, TypeEngineMetrics:
			return envelope, nil
		default:
			return KafkaEventEnvelope{}, fmt.Errorf("unknown typed transport envelope type %q", envelope.Type)
		}
	}
	return KafkaEventEnvelope{Type: TypeKV, Event: append([]byte(nil), value...)}, nil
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
