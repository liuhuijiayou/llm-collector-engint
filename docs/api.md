# gRPC 与 HTTP 接口

## gRPC 当前指标

`LucarioService.GetCurrentEngineMetrics` 查询一个模型当前全部实例：

```text
request:  model, max_age_ms
response: instances[
  address, load1?
]
```

`model` 必填，`max_age_ms` 必须大于 0。Discovery 中属于该模型的 Pod 始终返回；指标不存在或上次更新时间距今超过 `max_age_ms` 时，`load1` 不设置。该参数与 Redis 历史 retention 无关。

Lucario 消费 Kafka event 时生成 `lucario:load1`：Pod 名包含 `prefill` 时取 `sglang:ttft_slo_rate`，包含 `decode` 时取 `sglang:tpot_slo_rate`，否则取 `sglang:load1`，并计算全部样本的算术平均值。依赖指标没有样本或任一样本为 NaN/Inf 时不生成。gRPC 的 `load1` 直接读取该综合指标。

## gRPC KV Cache 块枚举

`LucarioService.ListCacheBlocks` 枚举指定 `model_service` + `role` 范围内 Worker 持有的全部 KV Cache Block 明细，用于排查/诊断：

```text
request:  request_id, model_service, role, pod_ip?, rank_id?
response: status, reason, workers[
  pod_ip, rank_id, total_blocks, blocks[
    block_hash, parent_hash?, media[], updated_at_ms
  ]
], returned_blocks
```

- `model_service`、`role` 必填，`role` 不允许 `SCHEDULE_ROLE_UNSPECIFIED`；`rank_id` 指定时 `pod_ip` 必须同时给出，否则返回 `InvalidArgument`。
- `pod_ip` 未指定时返回该 `(model, role)` 分片下所有 Worker；`rank_id` 未指定时返回该 `(model, role, pod_ip)` 下所有 Rank。
- `rank_id` 用 `optional` 是因为 `rank_id=0` 本身是合法 Rank，需要区分「未指定」与「指定为 0」。
- 结果按 `(pod_ip, rank_id, block_hash)` 升序，一次返回全量，不分页。
- `status` 取值：`OK`（有数据）、`MISS`（范围内无数据或模型分片不存在）、`UNAVAILABLE`（kvcache 服务未就绪）。
- 本接口不刷新 Worker 的 `lastAccess`，不影响 LRU 淘汰序；查询期间内存索引仍被 Kafka 事件并发更新，因此不保证快照一致性。

## HTTP 历史指标

```http
GET /v1/models/:model/engine-metrics?from_ms=...&to_ms=...&limit=...&cursor=...
```

- 时间范围必填，必须位于 Lucario 当前时间的最近 retention 窗口内，跨度不能超过 retention；边界允许 5 秒传输和时钟误差。
- `limit` 默认 1000、最大 5000。
- `cursor` 使用上一页返回的 `next_cursor`。
- 相同 observed timestamp 的记录不会跨页拆分，因此一页可能略多于 limit。
- 响应按 cluster/pod_uid 分组，包含完整 observations。
- observations 包含原始指标和消费时生成的 `lucario:load1`。
- MsgPack 和 gRPC 中的 NaN/Inf 在 HTTP JSON 中输出 `null`。

`/healthz` 和静态前端行为保持不变。服务退出期间 HTTP 返回 503，gRPC unary interceptor 返回 `Unavailable`。
