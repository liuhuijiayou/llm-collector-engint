// Package kvcache defines the placeholder KV event service.
package kvcache

import (
	"log/slog"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

type Service struct {
	redis     *redis.Client
	discovery *discovery.Discovery
}

func New(redis *redis.Client, discovery *discovery.Discovery) *Service {
	return &Service{redis: redis, discovery: discovery}
}

// Handle 处理一条 KV 消息：Layer B 解码 Payload 里的 KVEventBatch，再遍历分发。
//
// KV block 是链式哈希，batch 内事件有因果依赖，因此解码遵循「全有或全无」：
// 任意事件解码失败或未知 tag，DecodeBatch 会整条失败，这里直接 Drop 并告警，
// 缺失的序号由 Sequence gap 重放兜底（后续实现），避免半条处理导致链断裂。
func (svc *Service) Handle(msg events.KafkaKVEventMessage) events.Result {
	batch, err := kvevent.DecodeBatch(msg.Payload)
	if err != nil {
		slog.Error("drop kv batch: decode failed",
			"instance", msg.InstanceName, "sequence", msg.Sequence, "err", err)
		return events.Result{Disposition: events.Drop, Err: err}
	}

	for _, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			// TODO(handler): 写入链式哈希拓扑到 Redis。
		case kvevent.KindBlockRemoved:
			// TODO(handler): 从 Redis 删除对应 block。
		case kvevent.KindAllBlocksCleared:
			// TODO(handler): 清空该实例的全部 block。
		}
	}
	return events.Result{Disposition: events.Ack}
}
