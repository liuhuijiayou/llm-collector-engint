# Kafka 事件契约

Lucario 的每个实例都消费同一个 Topic。Consumer group 为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-${podSuffix}` 的全小写形式，因此不同实例各自收到完整事件流。每条消息为 JSON，顶层 `type` 决定处理模块。

KV 与 Metrics handler 在同步处理开始时读取当前 `isLeader` 状态。

## KV Cache 事件

```json
{
  "type": "kv",
  "kv": {
    "model": "model-a",
    "instance_id": "engine-1",
    "kind": "BlockStored",
    "block_hashes": [101, 102, 103]
  }
}
```

Consumer 当前只要求 `kv`、`model` 和 `instance_id` 非空。`kind` 与 `block_hashes` 会原样交给 KV handler，不在 envelope 层校验。当前 KV handler 是占位实现，会同步接收事件但不执行操作。

## Metrics 事件

```json
{
  "type": "metrics",
  "metrics": {
    "instance_id": "engine-1",
    "timestamp_ms": 1752739200000,
    "values": {
      "gpu_utilization": 0.82,
      "kv_cache_usage": 0.61
    }
  }
}
```

Consumer 当前只要求 `metrics` 和 `instance_id` 非空。`timestamp_ms` 和 `values` 不在 envelope 层校验。当前 Metrics handler 是占位实现，会同步接收事件但不执行操作。

## 处理行为

| 事件 | Consumer 行为 |
| --- | --- |
| 合法事件 | 在 Kafka callback 内同步调用对应 handler |
| 非法事件或 handler panic | 记录 topic、partition、offset、payload 大小和 SHA-256 后跳过 |

Consumer 使用手动标记与提交：业务成功或明确不可重试的 `Drop` 才推进 offset；Redis 等临时错误会持续退避，且不提交该消息。进程在 Redis 成功后、Kafka Commit 前崩溃时可能重复消费，因此 handler 必须保持幂等。同一 partition 内顺序处理，不同 partition 可以并发处理。
