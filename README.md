# Lucario

Lucario 当前提供推理实例发现与实时状态服务的运行框架：从 Kconf 加载配置，使用 Redis lease 选出单个 leader，监听 Kafka 事件，并提供健康检查和内嵌前端。

当前领域实现仍为空：KV Cache 与 Metrics handler 对合法事件直接返回 `Ack`，没有写入 Redis；gRPC service 和 HTTP `/v1` 业务路由也尚未实现。

```text
Kubernetes Pods → Discovery → leader 内存实例列表
Kafka → Consumer → 事件校验与有序提交 → KV Cache / Metrics 占位 handler
Redis → 健康检查与 leader lease
HTTP → /healthz 与内嵌前端
```

## 启动

```bash
MY_POD_NAME=lucario-0 \
KCONF_KEY=lucario.runtime \
AUTO_PORT0=8080 \
AUTO_PORT1=50051 \
lucario
```

- `MY_POD_NAME` 必须是单个文件名，用于生成日志目录。
- `KCONF_KEY` 指向 JSON 运行配置。
- `AUTO_PORT0` 是所有副本监听的 HTTP 端口。
- `AUTO_PORT1` 是 leader 启动的 KESS gRPC 端口。

日志写入 `/home/web_server/kuaishou-runner/logs/$MY_POD_NAME/lucario.log`，单文件达到 100MB 时轮转，最多保留 10 个历史文件。

```json
{
  "kess_service_name": "lucario",
  "bizdef": "your_bizdef",
  "kafka_topic": "lucario-events",
  "kafka_group": "lucario",
  "kafka_commit_batch_size": 1000,
  "kafka_commit_interval_seconds": 3,
  "kafka_partition_queue_capacity": 1000,
  "redis_resource": "lucario",
  "leader_lease_seconds": 15,
  "leader_renew_seconds": 5,
  "k8s_map": {
    "cluster-a": "<KUBECONFIG_YAML>"
  },
  "excluded_dc": "",
  "discovery_k8s": {
    "port_env_key": "AUTO_PORT3"
  }
}
```

Kafka 的三个数值配置省略或设为 `0` 时分别默认 `1000`、`3` 秒和每 partition `1000` 条待处理消息。`discovery_k8s.port_env_key` 默认是 `AUTO_PORT3`。

## 当前服务行为

- 候选副本在 Redis 可用后让 `/healthz` 返回 `200`，其他 HTTP path 返回 `503`。
- leader 启动 Kubernetes discovery、Kafka consumer 和空的 KESS gRPC service，并开放内嵌前端。
- Kafka handler 返回 `Ack` 或 `Drop` 后按顺序标记 offset；返回 `Retry` 时退避重试。
- 每个 Kafka partition 的待处理消息数量受 `kafka_partition_queue_capacity` 限制，满载时停止从该 partition 接收更多消息。
- 收到 SIGINT/SIGTERM 后先停止对外服务，再等待 leader 组件关闭。

## 文档

- [架构与运行模型](docs/architecture.md)
- [Kafka 事件契约](docs/kafka-events.md)
- [当前存储状态](docs/storage.md)
- [当前 gRPC 与 HTTP 接口](docs/api.md)
- [前端开发与调试](docs/frontend.md)

## Container image

`Dockerfile` 在 Node stage 构建 React 前端，将 `web/dist` 嵌入 Go binary，再把 binary 复制到最终镜像。最终容器不包含 Node 或前端源码。
