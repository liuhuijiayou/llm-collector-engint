# 当前 gRPC 与 HTTP 接口

## HTTP

所有副本在 `AUTO_PORT0` 监听 HTTP。

| Method | Path | 当前行为 |
| --- | --- | --- |
| `GET` | `/healthz` | 实例 ready 时返回 `200 ok`，退出时返回 `503` |
| `GET` | `/` 及静态资源 | 每个实例从嵌入的 `web/dist` 提供前端文件 |
| 任意 | 其他 path | 实例运行时交给静态文件 server，文件不存在时返回 `404`；退出时返回 `503` |

当前没有 `/v1` HTTP 业务路由。前端 API client 已包含 `/v1/instances`、`/v1/match_prefix` 和 `/v1/metrics/...` 请求，但这些请求在当前后端会返回 `404`。

## gRPC

每个实例都在 `AUTO_PORT1` 创建 KESS gRPC server，并注册 `LucarioService`。当前 proto service 没有任何 RPC method。

Unary interceptor 仅在实例退出时返回 gRPC `Unavailable`；leader 状态不影响 gRPC 服务。
