# Kafka 事件契约

Lucario 的每个实例都消费同一个 Topic。Consumer group 为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-${podSuffix}` 的全小写形式，因此不同实例各自收到完整事件流。每条消息为 JSON，顶层 `type` 决定处理模块。

KV 与 Metrics handler 在实际执行时接收当前 `isLeader` 状态；排队期间发生切主时使用执行瞬间的状态。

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

Consumer 当前只要求 `kv`、`model` 和 `instance_id` 非空。`kind` 与 `block_hashes` 会原样交给 KV handler，不在 envelope 层校验。当前 KV handler 是占位实现，对通过 envelope 校验的事件返回 `Ack`。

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

Consumer 当前只要求 `metrics` 和 `instance_id` 非空。`timestamp_ms` 和 `values` 不在 envelope 层校验。当前 Metrics handler 是占位实现，对通过 envelope 校验的事件返回 `Ack`。

## 处理结果

| Result | Consumer 行为 |
| --- | --- |
| `Ack` | 标记为成功，等待批次或周期提交 offset |
| `Drop` | 记录 topic、partition、offset、payload 大小和 SHA-256 后推进 offset |
| `Retry` | 阻塞该类型的处理队列并退避重试，不推进 offset |

非法 JSON、未知 `type`、缺失 model 或 instance ID 的消息会返回 `Drop`。同一 partition 的 KV 和 Metrics 可以并行执行，但 offset 只按原始消息顺序推进。

每个 partition 的未连续完成消息数由 `kafka_partition_queue_capacity` 限制，默认 1000。容量满时停止从该 partition 接收更多消息；session 取消会解除等待。
