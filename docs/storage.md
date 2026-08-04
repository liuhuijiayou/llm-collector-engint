# EngineMetrics 存储

当前 Leader 在内存中保存每个 `{cluster,pod_uid}` 最新观测，仅接受不早于当前快照的更新。当前 gRPC 查询以 Discovery 的当前模型实例为准，并按 `max_age_ms` 过滤。

仅 Leader 写 Redis 历史：

```text
lucario:engine_metrics:{<model>}:<cluster>:<pod_uid>:data:<observed_ms>
lucario:engine_metrics:{<model>}:index
```

- Data 是 MsgPack String，保存 `{metrics}`，TTL 为 retention 加 5 分钟。
- Index 是 ZSet，score 为 `observed_ms`，member 为 `cluster/pod_uid/observed_ms`。
- 每次写入在一个 Redis 事务中执行 SET、ZADD、过期索引清理和 EXPIRE。
- 超过 retention 的迟到事件不写入；查询遇到已过期或无效数据时跳过。

历史驻留时间由必填配置 `engine_metrics_retention_seconds` 控制。不使用实例级 ZSet，也不从 Redis 恢复本机当前快照。
