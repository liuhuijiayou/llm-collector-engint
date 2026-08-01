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
// metrics 事件暂无生产端产出，这里保留空实现以维持 consumer 的路由结构完整。
func (svc *Service) Handle(msg events.KafkaKVEventMessage, isLeader bool) events.Result {
	return events.Result{Disposition: events.Ack}
}
