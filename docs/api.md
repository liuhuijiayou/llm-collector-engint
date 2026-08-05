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
