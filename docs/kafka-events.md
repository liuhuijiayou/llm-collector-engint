# Kafka 事件契约与上游边界

本文同时描述 `llm-engine-collector` 的当前生产格式，以及 Lucario 对 typed envelope 和历史扁平格式的兼容行为。

## 1. 端到端事件来源

Lucario 不直接连接推理引擎：

```text
SGLang Inference Engine
  └── ZMQ PUB [topic, sequence, payload]
        ↓
llm-engine-collector
  ├── ZMQ SUB 首次消费
  ├── 附加 instance_name
  └── MsgPack 编码并生产到 Kafka
        ↓
Kafka
        ↓
Lucario Consumer
```

`llm-engine-collector` 是轻量转发器：它不解析 `BlockStored`、`BlockRemoved` 或 KV hash，也不解码/修改 payload 中的 SGLang `KVEventBatch`。具体领域解码和状态维护由 Lucario 完成。

## 2. SGLang → collector：ZMQ 三帧

collector 按 `(InstanceName, DPRank)` 建立 ZMQ SUB。每条引擎消息为：

```text
frame[0] topic     []byte
frame[1] sequence  8 字节大端 uint64
frame[2] payload   MsgPack 编码的 KVEventBatch
```

- `topic` 是 ZMQ 订阅主题，不是 Kafka topic。
- `sequence` 是引擎事件序号，Lucario 用它检测重复和 gap。
- `payload` 是不透明的 SGLang 原生数据，由 Lucario Layer B 解码。
- collector 可在生命周期清理场景合成 `sequence=0` 的 `AllBlocksCleared`。

## 3. collector 的 Kafka 生产格式

collector 当前以 MsgPack 编码 typed envelope：

```go
type KafkaKVEnvelope struct {
    Type  string              `msgpack:"type"`  // "kv"
    Event KafkaKVEventMessage `msgpack:"event"`
}

type KafkaKVEventMessage struct {
    InstanceName string `msgpack:"instance_name"`
    Topic        []byte `msgpack:"topic"`
    Sequence     uint64 `msgpack:"sequence"`
    Payload      []byte `msgpack:"payload"`
}
```

概念结构：

```text
Kafka record value
└── KafkaKVEnvelope
    ├── type = "kv"
    └── event = KafkaKVEventMessage
        ├── instance_name
        ├── topic       ← ZMQ frame[0]
        ├── sequence    ← ZMQ frame[1]
        └── payload     ← ZMQ frame[2]，原样透传
```

Kafka message key 为 `instance_name`。collector 使用该 key 选择 partition，因此同一引擎实例的各 rank 事件进入同一 partition，并按生产顺序交给下游。

collector 的 Metrics 记录使用相同的 typed-envelope 思路：

```text
{type: "engine_metrics", event: {cluster_name, pod_uid, observed_at, status, metrics}}
```

Lucario 保留正常的 `observed_at`；若其晚于 Lucario 当前时间，则按当前时间记录，避免未来时间戳长期占据当前快照。

## 4. Lucario 当前消费格式

Lucario 的 `pkg/consumer/events.DecodeMessage` 支持两种格式：

1. collector 当前生产的 typed envelope；
2. 历史 Kafka 中可能存在的旧扁平 KV record。

旧扁平结构为：

```go
type KafkaKVEventMessage struct {
    InstanceName string `msgpack:"instance_name"`
    Topic        []byte `msgpack:"topic"`
    Sequence     uint64 `msgpack:"sequence"`
    Payload      []byte `msgpack:"payload"`
}
```

解码顺序：

- 先探测 `type/event`；存在任一外层字段就按 typed envelope 严格处理，不静默降级；
- `type="kv"`：把 `event` 解码为 `KafkaKVEventMessage`；
- `type="engine_metrics"`：提取 `cluster_name` 和 `pod_uid`，把 event 原始 msgpack 保存为内部 `Payload` 并路由到 Metrics handler；
- 没有 `type/event`：回退解码旧扁平 KV；
- 未知 type、缺少 type/event 或损坏 MsgPack：返回不可重试协议错误。

通用传输层要求：

- KV 的 `instance_name` 非空；EngineMetrics 的 `cluster_name`、`pod_uid` 非空；
- `payload` 非空；
- typed envelope 的 `type` 优先决定路由，避免 KV 的 ZMQ topic 恰好为 `metrics` 时误路由；
- 仅对旧扁平格式使用 `topic == "metrics"` 进入 Metrics handler，其他值进入 KV handler。

KV handler 再把 `payload` 解码为：

```text
KVEventBatch = [ts, events, attn_dp_rank]

events:
  BlockStored      = [tag, hashes, parent, token_ids, block_size, lora_id, medium]
  BlockRemoved     = [tag, block_hashes, medium]
  AllBlocksCleared = [tag]
```

## 5. 兼容实现状态

collector 当前生产的完整 record：

```text
KafkaKVEnvelope{type, event}
```

以及历史扁平 record：

```text
KafkaKVEventMessage{instance_name, topic, sequence, payload}
```

Lucario 现已同时兼容。测试覆盖 typed KV、旧扁平 KV、typed Metrics、未知 type、残缺 typed envelope、损坏 MsgPack、空 payload，以及 typed type 覆盖内层 ZMQ topic 的路由优先级。

typed Metrics 当前只完成传输层识别和路由；`pkg/metrics` 尚未解析 event payload 或持久化指标。

## 6. Lucario Consumer 与提交行为

Lucario 使用稳定 consumer group：

```text
${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-kv-leader
```

group 名转为小写且不包含 Pod 名。只有获得 Redis leader lease 的 Lucario 进程启动 Consumer，接任者从同一 group 的已提交 offset 继续。

Consumer 使用 `ManualCommit + ManualMark`：

| 处理结论 | 行为 |
| --- | --- |
| `Ack` | 再次确认 lease 有效，然后 Mark 并同步 Commit |
| `Retry` | 100ms 起指数退避，最大 5s；持续重试同一消息，不提交 offset |
| `Drop` | 对明确不可重试的协议/数据错误记录证据；确认 lease 后提交 offset |
| handler panic / 未知 disposition / 失租 | 不提交 offset，交给下一任 leader 重放 |

同一 partition 内按 Kafka 顺序同步处理，不同 partition 可并发进入 Consumer callback；KV Service 当前通过全局 `mutationMu` 串行化实际变更链路。
