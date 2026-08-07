# Kafka 事件契约与上游边界

本文描述 `llm-engine-collector` 当前生产的 typed envelope，以及 Lucario Layer A 的严格消费行为。无 `type/event` 外层的历史扁平格式已废弃，不再接受。

## 1. 端到端事件来源

```text
SGLang Inference Engine
  └── ZMQ PUB [topic, sequence, payload]
        ↓
llm-engine-collector
  ├── ZMQ SUB 首次消费
  ├── 附加 cluster_name / pod_uid
  └── MsgPack 编码 typed envelope 并生产到 Kafka
        ↓
Kafka
        ↓
Lucario Consumer
```

collector 不解析 `BlockStored`、`BlockRemoved`、KV hash，也不解码或修改 payload 中的 SGLang `KVEventBatch`。领域解码和状态维护由 Lucario 完成。

## 2. SGLang → collector：ZMQ 三帧

每条引擎消息为：

```text
frame[0] topic     []byte
frame[1] sequence  8 字节大端 uint64
frame[2] payload   MsgPack 编码的 KVEventBatch
```

- `topic` 是 ZMQ 订阅主题，不是 Kafka topic。
- `sequence` 用于 Lucario 检测重复和 gap。
- `payload` 由 Lucario Layer B 二次解码。
- collector 可在生命周期清理场景合成 `sequence=0` 的 `AllBlocksCleared`。

## 3. collector 的 Kafka 生产格式

Kafka record value 必须是 MsgPack 编码的 typed envelope。

### 3.1 KV 事件

```text
{
  "type": "kv",
  "event": {
    "cluster_name": string,
    "pod_uid": string,
    "topic": bytes,
    "sequence": uint64,
    "payload": bytes
  }
}
```

`payload` 是嵌套的 MsgPack `KVEventBatch`。Kafka SDK 对 `pod_uid` 执行 MurmurHash2（seed 0）并选择 partition；`cluster_name` 和 `type` 不参与选择。

### 3.2 引擎指标

```text
{
  "type": "engine_metrics",
  "event": {
    "cluster_name": string,
    "pod_uid": string,
    "observed_at": string,
    "metrics": map
  }
}
```

## 4. Lucario Layer A 消费行为

`pkg/consumer/events.DecodeMessage` 严格执行以下顺序：

1. 将 Kafka value 解码为 `{type,event}`。
2. 缺少 `type` 或 `event` 时返回不可重试协议错误。
3. `type="kv"`：解码 KV event，并将 `(cluster_name,pod_uid)` 归一化为下游使用的内部 `InstanceName`。
4. `type="engine_metrics"`：读取 cluster/pod 头部，保留完整 event MsgPack 并路由到 Metrics handler。
5. 未知 type 或损坏 MsgPack 返回不可重试协议错误。

Kafka 路由只由顶层 `type` 决定。内层 `topic` 是透传的 ZMQ 字段，不参与分派，即使其内容为 `metrics`，typed KV 仍进入 KV handler。

### 4.1 KV 身份归一化

```text
InstanceName = "v2."
             + base64url_no_padding(cluster_name)
             + "."
             + base64url_no_padding(pod_uid)
```

- `cluster_name` 与 `pod_uid` 必须同时存在。
- 新旧字段同时存在时，以 cluster/pod 身份为准。
- 历史 typed KV 若只有 `event.instance_name`，目前仍保留兼容。
- Raw URL-safe Base64 不包含 Redis Sink 使用的 `|` 分隔符。

### 4.2 传输层校验

- KV 归一化后的内部 `InstanceName` 必须非空。
- EngineMetrics 的 `cluster_name`、`pod_uid` 必须非空。
- 所有路由的内部 `Payload` 必须非空。
- 无 `type/event` 外层的扁平 KV 消息直接 Drop，不做格式回退。

## 5. Layer B KVEventBatch 解码

KV handler 对 Layer A 保留的 `payload` 再做一次 MsgPack 解码：

```text
KVEventBatch = [ts, events, attn_dp_rank]

events:
  BlockStored      = [tag, hashes, parent, token_ids, block_size, lora_id, medium]
  BlockRemoved     = [tag, block_hashes, medium]
  AllBlocksCleared = [tag]
```

Layer B 采用整批严格解码：数组长度错误、字段类型错误、未知 tag 或任一事件损坏都会使整个 batch 失败并 Drop。

## 6. Consumer 提交行为

Consumer 使用 Kafka 框架的自动 Mark 与后台周期 Commit，不再逐消息同步提交：

| 处理结论 | 行为 |
| --- | --- |
| KV 入队成功 | 再次确认 lease 有效，回调正常返回；框架 Mark，后台周期 Commit |
| KV Actor Retry | 当前 InstanceName 内有限重试；耗尽后记录并继续后续任务，offset 不回退 |
| 同步路径 `Ack` | 回调正常返回；框架 Mark，后台周期 Commit |
| 同步路径 `Retry` | 100ms 起指数退避，最大 5s；持续重试同一消息，不提交 offset |
| `Drop` | 记录不可重试协议或数据错误；确认 lease 后正常返回并进入自动提交 |
| handler panic | 转换成 Retry，停留在当前消息 |
| 未知 disposition / 失租 / shutdown abort | 回调非正常退出，阻止框架 Mark |

同一 partition 的 callback 仍按 Kafka 顺序接收消息，但 KV callback 在任务进入
对应 InstanceName Actor 后即可返回，因此同一 partition 中不同实例可以并发执行。
同一 InstanceName（包括它的不同 AttnDPRank）在 Actor 内保持串行。KV Service
通过每个 WorkerState 的独立锁保持单流 Cursor/Cache 事务顺序；不同 Worker
写入各自私有的 PrefixHash map，避免固定条带和共享 PrefixNode 的锁竞争。
