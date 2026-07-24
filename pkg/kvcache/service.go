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

func (svc *Service) Handle(event events.KVEvent, isLeader bool) events.Result {
	return events.Result{Disposition: events.Ack}
}
