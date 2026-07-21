# 当前 gRPC 与 HTTP 接口

## HTTP

所有副本在 `AUTO_PORT0` 监听 HTTP。

| Method | Path | 当前行为 |
| --- | --- | --- |
| `GET` | `/healthz` | ready 且 Redis Ping 成功时返回 `200 ok`，否则返回 `503` |
| `GET` | `/` 及静态资源 | leader 从嵌入的 `web/dist` 提供前端文件 |
| 任意 | 其他 path | 非 leader 返回 `503`；leader 交给静态文件 server，文件不存在时返回 `404` |

当前没有 `/v1` HTTP 业务路由。前端 API client 已包含 `/v1/instances`、`/v1/match_prefix` 和 `/v1/metrics/...` 请求，但这些请求在当前后端会返回 `404`。

## gRPC

leader 在 `AUTO_PORT1` 创建 KESS gRPC server，并注册 `LucarioService`。当前 proto service 没有任何 RPC method。

Unary interceptor 在非 leader 状态返回 gRPC `Unavailable`。候选副本不启动 KESS gRPC server。
