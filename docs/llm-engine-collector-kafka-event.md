# Kafka 消息格式

采集器通过同一个 `kafka.topic_id` 写入两类消息；内部 Kafka SDK 根据 kconf 将该逻辑 ID 解析为实际 Kafka 目标。消息 value 使用 MsgPack 编码，顶层 `type` 用于区分消息类型。

## KV 事件

顶层逻辑结构如下；这是 MsgPack map 的可读表示，不是 JSON：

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

| 字段 | MsgPack 类型 | 含义 |
| --- | --- | --- |
| `type` | string | 固定为 `kv` |
| `event.cluster_name` | string | 采集器启动时读取的 `CLUSTER_NAME` 环境变量 |
| `event.pod_uid` | string | 产生事件的 Pod UID |
| `event.topic` | binary | 引擎事件为 ZMQ 原始 topic；采集器生成的清理事件为空字节串，测试事件取 `test_mode.topic` |
| `event.sequence` | uint64 | 引擎事件为 ZMQ 原始 sequence；实例生命周期清理事件固定为 0 |
| `event.payload` | binary | SGLang 原生格式的 MsgPack `KVEventBatch`；引擎事件原样转发，采集器也会生成同格式的测试与 `AllBlocksCleared` 事件 |

`payload` 是嵌套的 MsgPack 数据。消费端应先解码外层信封，再将 `event.payload` 作为独立 MsgPack 数据解码。

外层信封不包含 DP rank 或“是否由采集器生成”的标记；DP rank 位于 `KVEventBatch` 内部。

## 引擎指标

顶层逻辑结构如下；这是 MsgPack map 的可读表示，不是 JSON：

```text
{
  "type": "engine_metrics",
  "event": {
    "cluster_name": string,
    "pod_uid": string,
    "observed_at": string,
    "status": string,
    "metrics": {
      <metric_name>: {
        "type": string,
        "samples": [
          {
            "value": float64,
            "labels": {<label_name>: <label_value>},
            "timestamp": int64  // 可选
          }
        ]
      }
    }
  }
}
```

| 字段 | MsgPack 类型 | 含义 |
| --- | --- | --- |
| `type` | string | 固定为 `engine_metrics` |
| `event.cluster_name` | string | 采集器启动时读取的 `CLUSTER_NAME` 环境变量 |
| `event.pod_uid` | string | 被采集的 Pod UID |
| `event.observed_at` | string | HTTP 请求得到响应或失败时记录的观测时间，UTC，格式为 `YYYY-MM-DDTHH:mm:ss.SSSZ` |
| `event.status` | string | `scraped`、`partial_scraped` 或 `failed` |
| `event.metrics` | map | 指标名到指标族的映射；采集失败时为空 map |
| `event.metrics.*.type` | string | `gauge`、`counter` 或 `untyped` |
| `event.metrics.*.samples` | array | 指标族中的样本列表 |
| `event.metrics.*.samples[].value` | float64 | 样本值 |
| `event.metrics.*.samples[].labels` | map[string]string | 样本标签 |
| `event.metrics.*.samples[].timestamp` | int64，可选 | Prometheus 样本时间戳，Unix 毫秒；源数据无时间戳时不编码该字段 |

状态含义：

| 状态 | 含义 |
| --- | --- |
| `scraped` | 请求成功，响应中出现的目标指标族均解析成功；响应不含目标指标时也属于此状态 |
| `partial_scraped` | 至少一个目标指标族解析成功，同时至少一个解析失败或类型不受支持 |
| `failed` | 请求失败、HTTP 状态码非 200、响应读取失败，或响应中出现的目标指标族全部解析失败 |

采集失败原因只用于采集器日志和 Prometheus 指标，不包含在 Kafka 消息中。

## Partition Selector

内部 SDK 对 `pod_uid` 执行 MurmurHash2（seed 为 0）并据此选择 partition。因此，在同一实际 topic 的 partition 列表不变时，同一 Pod UID 的消息进入同一 partition。`cluster_name` 和消息 `type` 不参与 partition 选择。

单条编码后的 value 不能超过 `kafka.max_message_bytes`；超限消息不会提交给 Kafka SDK。

## 消费端分派

消费端先从 MsgPack value 读取顶层 `type`：

- `kv`：按 KV 事件信封解码，并对 `event.payload` 再做一次 MsgPack 解码。
- `engine_metrics`：按引擎指标信封解码。

当前消息没有 schema version；字段名和结构以本文件描述的 MsgPack map 为准。
