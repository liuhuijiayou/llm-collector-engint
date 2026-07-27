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

// Handle processes an engine metrics event. event carries the instance ID,
// timestamp, and metric values. isLeader indicates whether this pod currently
// holds the leader lease.
func (svc *Service) Handle(event events.MetricsEvent, isLeader bool) error {
	return nil
}
