# 当前存储状态

## Redis

当前代码只在以下位置使用 Redis：

| Key/operation | 用途 |
| --- | --- |
| `lucario:leader` | 使用 `SET NX` 获取 lease，Lua 脚本续租和释放 lease；本地使用从 Redis 请求开始时间计算的保守 deadline |

`pkg/kvcache` 和 `pkg/metrics` 持有 Redis client，但 handler 当前直接返回 `Ack`，没有读写任何领域 key。

## 实例本地状态

每个实例的 `pkg/discovery` 使用 Kubernetes informer 和内存 map 保存当前可用的推理实例。实例按 model name 和 address 索引；数据来自 Pod label、环境变量、annotation、IP、节点信息和 ready 状态。

当前没有 KV Cache 本地索引，也没有从 Redis 恢复 KV 或 Metrics 状态的逻辑。切主不会重建 Discovery；它只在实例进程停止时随 context 关闭。
