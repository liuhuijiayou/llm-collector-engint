// Package events defines the Kafka transport envelope (Layer A) used by Lucario
// consumers. The domain event contract + decoder (原 Layer B) now lives in the
// standalone package pkg/kvevent.
//
// 消息分层：
//
//	Layer A（传输层，本包）：collector 当前写入带 type/event 的 typed envelope；
//	  历史消息可能是扁平 KafkaKVEventMessage。本包兼容两种格式，提取生产实例、
//	  序号和不透明 Payload，并把 typed engine_metrics 事件路由到占位 Metrics handler。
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
	// TypeMetrics 标识 Lucario 内部的引擎指标处理路由。
	TypeMetrics = "metrics"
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

	// route 只由 DecodeMessage 填充，不进入 wire format。typed envelope 的 type
	// 优先于内层 ZMQ Topic；旧扁平消息继续通过 Topic 推断路由。
	route string
}

// typedEnvelope 是 collector 当前生产的 Kafka 外层信封。Event 保留原始
// msgpack，使 KV 与 engine_metrics 可以在判别 Type 后分别解码。
type typedEnvelope struct {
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

type MetricsEvent struct {
	ClusterName string                  `msgpack:"cluster_name"`
	PodUID      string                  `msgpack:"pod_uid"`
	ObservedAt  string                  `msgpack:"observed_at"`
	Status      string                  `msgpack:"status"`
	Metrics     map[string]MetricFamily `msgpack:"metrics"`
}

type engineMetricsHeader struct {
	ClusterName string `msgpack:"cluster_name"`
	PodUID      string `msgpack:"pod_uid"`
}

func (e MetricsEvent) Validate() error {
	if e.ClusterName == "" || e.PodUID == "" || e.ObservedAt == "" {
		return fmt.Errorf("invalid engine metrics event")
	}
	return nil
}

// DecodeMessage 从 Kafka record value 解码 Layer A 传输信封。它优先识别
// collector 当前的 {type,event} typed envelope，并兼容历史扁平 KV 消息。
func DecodeMessage(value []byte) (KafkaKVEventMessage, error) {
	var envelope typedEnvelope
	if err := msgpack.Unmarshal(value, &envelope); err != nil {
		return KafkaKVEventMessage{}, fmt.Errorf("decode transport envelope: %w", err)
	}
	if envelope.Type != "" || len(envelope.Event) > 0 {
		return decodeTypedEnvelope(envelope)
	}

	var msg KafkaKVEventMessage
	if err := msgpack.Unmarshal(value, &msg); err != nil {
		return KafkaKVEventMessage{}, fmt.Errorf("decode legacy transport message: %w", err)
	}
	return msg, nil
}

func decodeTypedEnvelope(envelope typedEnvelope) (KafkaKVEventMessage, error) {
	if envelope.Type == "" {
		return KafkaKVEventMessage{}, fmt.Errorf("typed transport envelope missing type")
	}
	if len(envelope.Event) == 0 {
		return KafkaKVEventMessage{}, fmt.Errorf("typed transport envelope missing event")
	}

	switch envelope.Type {
	case TypeKV:
		var msg KafkaKVEventMessage
		if err := msgpack.Unmarshal(envelope.Event, &msg); err != nil {
			return KafkaKVEventMessage{}, fmt.Errorf("decode typed kv event: %w", err)
		}
		msg.route = TypeKV
		return msg, nil
	case TypeEngineMetrics:
		var header engineMetricsHeader
		if err := msgpack.Unmarshal(envelope.Event, &header); err != nil {
			return KafkaKVEventMessage{}, fmt.Errorf("decode typed engine metrics event: %w", err)
		}
		return KafkaKVEventMessage{
			ClusterName: header.ClusterName,
			PodUID:      header.PodUID,
			Topic:       []byte(TypeMetrics),
			Payload:     append([]byte(nil), envelope.Event...),
			route:       TypeMetrics,
		}, nil
	default:
		return KafkaKVEventMessage{}, fmt.Errorf("unknown typed transport envelope type %q", envelope.Type)
	}
}

// Validate 校验 Layer A 传输层不变量。Payload 的语义由 Layer B 校验，这里不做。
func (m KafkaKVEventMessage) Validate() error {
	if RouteOf(m) == TypeMetrics {
		if m.ClusterName == "" || m.PodUID == "" {
			return fmt.Errorf("transport envelope missing cluster_name or pod_uid")
		}
	} else if m.InstanceName == "" {
		return fmt.Errorf("transport envelope missing instance_name")
	}
	if len(m.Payload) == 0 {
		return fmt.Errorf("transport envelope has empty payload")
	}
	return nil
}

// RouteOf 判别内部处理路由。collector typed envelope 的 type 优先；旧扁平
// 消息没有外层类型，继续依据 ZMQ Topic 推断。空 Topic、"kv" 与未知 Topic
// 都视为 KV；"metrics" 路由到占位 Metrics handler。
func RouteOf(m KafkaKVEventMessage) string {
	if m.route != "" {
		return m.route
	}
	switch string(m.Topic) {
	case TypeMetrics:
		return TypeMetrics
	default:
		return TypeKV
	}
}
