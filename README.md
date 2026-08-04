# Lucario

Lucario 提供推理实例发现与实时状态服务：从 Kconf 加载配置，使用 Redis lease 选出单个 leader，监听 Kafka 事件，并提供 gRPC、HTTP 和内嵌前端。

```text
Kubernetes Pods → Discovery → 每个实例的内存实例列表
Kafka EngineMetrics → 每实例当前快照
                         └→ Leader → Redis 历史
gRPC → 当前模型实例指标
HTTP/Web → 模型历史指标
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
- Kafka consumer group 为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-kv-leader` 的全小写形式。
- `KCONF_KEY` 指向 JSON 运行配置。
- `AUTO_PORT0` 是所有副本监听的 HTTP 端口。
- `AUTO_PORT1` 是每个实例启动的 KESS gRPC 端口。

日志写入 `/home/web_server/kuaishou-runner/logs/$MY_POD_NAME/lucario.log`，单文件达到 100MB 时轮转，最多保留 10 个历史文件。

```json
{
  "kess_service_name": "lucario",
  "bizdef": "your_bizdef",
  "kafka_topic": "lucario-events",
  "kafka_partition_count": 4,
  "redis_resource": "lucario",
  "engine_metrics_retention_seconds": 3600,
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
`engine_metrics_retention_seconds` 必填且必须大于 0；生产环境建议 `3600`，测试环境可设为 `600`。

## 当前服务行为

- 只有持有 leader lease 的副本恢复 Redis snapshot、启动固定 group 的 Kafka consumer，并开放 HTTP/gRPC 服务。
- KV 和 EngineMetrics 共用 Kafka consumer；EngineMetrics 当前快照保存在 leader 内存，历史数据写入 Redis。
- Kafka 使用手动提交：处理成功或不可重试的协议错误才推进 offset，Redis 等临时失败会阻塞当前 partition 并持续重试。
- 失去 leader lease 会停止当前进程的服务流程，接任 leader 从相同 consumer group 的已提交 offset 继续。
- 收到 SIGINT/SIGTERM 后立即清除健康、服务和 leader 状态；Kafka、KESS、HTTP、elector 和 Discovery 并行停止，KESS 优先 graceful stop，随后关闭 Redis，全部共用一个 10 秒停机期限，超时后强制退出。

## 文档

- [架构与运行模型](docs/architecture.md)
- [HTML 版总体架构](docs/architecture.html)
- [Kafka 事件契约](docs/kafka-events.md)
- [存储模型](docs/storage.md)
- [gRPC 与 HTTP 接口](docs/api.md)
- [前端开发与调试](docs/frontend.md)
- [性能微基准与首版基线](docs/performance-baseline.md)

## Container image

`Dockerfile` 在 Node stage 构建 React 前端，将 `web/dist` 嵌入 Go binary，再把 binary 复制到最终镜像。最终容器不包含 Node 或前端源码。
