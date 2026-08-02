# Lucario

Lucario 当前提供推理实例发现与实时状态服务的运行框架：从 Kconf 加载配置，使用 Redis lease 选出单个 leader，监听 Kafka 事件，并提供健康检查和内嵌前端。

当前领域实现仍为空：KV Cache 与 Metrics handler 会同步接收合法事件，但不写入 Redis；gRPC service 和 HTTP `/v1` 业务路由也尚未实现。

```text
Kubernetes Pods → Discovery → 每个实例的内存实例列表
Kafka → 每实例 Consumer → 事件校验与同步处理 → 自动提交 offset
Redis → leader lease
HTTP → /healthz 与内嵌前端
```

## 启动

```bash
MY_POD_NAME=lucario-0 \
KWS_SERVICE_NAME=lucario \
KWS_SERVICE_PAZ=HB1AZ1 \
KWS_SERVICE_STAGE=PROD \
KCONF_KEY=lucario.runtime \
AUTO_PORT0=8080 \
AUTO_PORT1=50051 \
lucario
```

- `MY_POD_NAME` 必须是单个文件名，用于生成日志目录。
- Kafka consumer group 为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-${MY_POD_NAME 最后一段}` 的全小写形式。
- `KCONF_KEY` 指向 JSON 运行配置。
- `AUTO_PORT0` 是所有副本监听的 HTTP 端口。
- `AUTO_PORT1` 是每个实例启动的 KESS gRPC 端口。

日志写入 `/home/web_server/kuaishou-runner/logs/$MY_POD_NAME/lucario.log`，单文件达到 100MB 时轮转，最多保留 10 个历史文件。

```json
{
  "kess_service_name": "lucario",
  "bizdef": "your_bizdef",
  "kafka_topic": "lucario-events",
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

`discovery_k8s.port_env_key` 默认是 `AUTO_PORT3`。

## 当前服务行为

- 每个副本都启动 Kubernetes discovery、领域 service、独立 group 的 Kafka consumer 和 KESS gRPC server，并开放内嵌前端。
- 日志初始化后，Kconf、Redis、Kubernetes discovery、Kafka 和 KESS 共用一个 1 分钟启动期限。HTTP listener 建立且 KESS 首次注册后 `/healthz` 返回 `200`；后续 KESS 心跳失败只由 SDK 记录，不改变 ready。Kafka 不作为正向 ready 条件，但 Kafka consumer 在启动或运行时退出仍会触发进程退出。Redis 和 leader lease 只决定传给 Kafka handler 的 `isLeader`。
- 失租只把 `isLeader` 设为 `false`，不影响服务和健康状态；重新获得 lease 时再设为 `true`。
- Kafka 在 callback 内同步校验和处理事件；callback 返回后由框架自动标记并提交 offset。
- 非法事件和 handler panic 会记录日志后跳过；应用不重试。进程在 offset 提交前崩溃或发生 rebalance 时可能重复消费，当前项目接受该语义，handler 必须保持幂等。
- 收到 SIGINT/SIGTERM 后立即清除健康、服务和 leader 状态；Kafka、KESS、HTTP、elector 和 Discovery 并行停止，KESS 优先 graceful stop，随后关闭 Redis，全部共用一个 10 秒停机期限，超时后强制退出。

## 文档

- [架构与运行模型](docs/architecture.md)
- [HTML 版总体架构](docs/architecture.html)
- [Kafka 事件契约](docs/kafka-events.md)
- [当前存储状态](docs/storage.md)
- [当前 gRPC 与 HTTP 接口](docs/api.md)
- [前端开发与调试](docs/frontend.md)

## Container image

`Dockerfile` 在 Node stage 构建 React 前端，将 `web/dist` 嵌入 Go binary，再把 binary 复制到最终镜像。最终容器不包含 Node 或前端源码。
