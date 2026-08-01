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

应用不重试。callback 返回后由 Kafka 框架自动标记消息并按默认周期提交 offset；进程在提交前崩溃或发生 rebalance 时可能重复消费，当前项目接受该语义，handler 必须保持幂等。同一 partition 内顺序处理，不同 partition 可以并发处理。
