// Package kvcache defines the placeholder KV event service.
package kvcache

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

// Handle processes a KV cache invalidation event. event carries the model/instance
// and affected block hashes. isLeader indicates whether this pod currently holds the
// leader lease.
func (svc *Service) Handle(event events.KVEvent, isLeader bool) error {
	return nil
}
