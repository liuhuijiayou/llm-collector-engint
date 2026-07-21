# 当前存储状态

## Redis

当前代码只在以下位置使用 Redis：

| Key/operation | 用途 |
| --- | --- |
| `PING` | 启动前等待 Redis 可用，并响应 HTTP `/healthz` |
| `lucario:leader` | 使用 `SET NX` 获取 lease，Lua 脚本续租和释放 lease |

`pkg/kvcache` 和 `pkg/metrics` 持有 Redis client，但 handler 当前直接返回 `Ack`，没有读写任何领域 key。

## Leader 本地状态

`pkg/discovery` 使用 Kubernetes informer 和内存 map 保存当前可用的推理实例。实例按 model name 和 address 索引；数据来自 Pod label、环境变量、annotation、IP、节点信息和 ready 状态。

当前没有 KV Cache 本地索引，也没有从 Redis 恢复 KV 或 Metrics 状态的逻辑。leader 停止时 Discovery 随 context 关闭；新 leader 从 Kubernetes informer cache 重新建立实例列表。
