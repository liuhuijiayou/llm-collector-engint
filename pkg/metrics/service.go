// Package metrics defines the placeholder engine metrics service.
package metrics

import (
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

// metrics 事件暂不处理，Handle 先注释掉；Service 本身仍供 gRPC/HTTP API 使用。
// func (svc *Service) Handle(events.MetricsEvent) events.Result {
// 	return events.Result{Disposition: events.Ack}
// }
