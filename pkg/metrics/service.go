// Package metrics defines the placeholder engine metrics service.
package metrics

import (
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

type Service struct {
	redis     *redis.Client
	discovery *discovery.Discovery
}

func New(redis *redis.Client, discovery *discovery.Discovery) *Service {
	return &Service{redis: redis, discovery: discovery}
}

// Handle processes an engine metrics event. msg is the Layer A transport
// envelope; its Payload carries the metrics values. isLeader indicates whether
// this pod currently holds the leader lease.
//
// collector 可以生产 engine_metrics typed envelope；Layer A 会把其 event 原始
// msgpack 放入 msg.Payload。领域解析与存储尚未实现，因此这里暂时直接 Ack。
func (svc *Service) Handle(msg events.KafkaKVEventMessage, isLeader bool) events.Result {
	return events.Result{Disposition: events.Ack}
}
