// Package grpc provides the gRPC server framework.
package grpc

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/grpc/pb"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedLucarioServiceServer
	kvcache *kvcache.Service
	metrics *enginemetrics.Service
	active  atomic.Bool
}

func NewServer() *Server { return &Server{} }

func (s *Server) SetServices(kvcache *kvcache.Service, metrics *enginemetrics.Service) {
	s.kvcache = kvcache
	s.metrics = metrics
}

func (s *Server) Register(server *grpcgo.Server) {
	pb.RegisterLucarioServiceServer(server, s)
}

func (s *Server) SetActive(active bool) { s.active.Store(active) }

func (s *Server) GetCurrentEngineMetrics(_ context.Context, request *pb.GetCurrentEngineMetricsRequest) (*pb.GetCurrentEngineMetricsResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "model is required")
	}
	model := strings.TrimSpace(request.GetModel())
	if model == "" {
		return nil, status.Error(codes.InvalidArgument, "model is required")
	}
	maxAge, err := engineMetricsMaxAge(request.GetMaxAgeMs())
	if err != nil {
		return nil, err
	}

	snapshots := s.metrics.Current(model, maxAge)
	response := &pb.GetCurrentEngineMetricsResponse{Instances: make([]*pb.EngineMetricsInstance, 0, len(snapshots))}
	for _, snapshot := range snapshots {
		instance := snapshot.Instance
		item := &pb.EngineMetricsInstance{
			Model:      instance.ModelName,
			Cluster:    instance.ClusterName,
			Pod:        instance.PodName,
			PodUid:     instance.PodUID,
			Address:    instance.Address,
			Labels:     instance.Labels,
			Dc:         instance.DC,
			ObservedMs: snapshot.ObservedMs,
			Status:     snapshot.Status,
			Metrics:    metricFamilies(snapshot.Metrics),
		}
		if instance.DPRank != nil {
			value := int32(*instance.DPRank)
			item.DpRank = &value
		}
		response.Instances = append(response.Instances, item)
	}
	return response, nil
}

func engineMetricsMaxAge(requestedMs int64) (time.Duration, error) {
	if requestedMs < 0 {
		return 0, status.Error(codes.InvalidArgument, "max_age_ms must not be negative")
	}
	const maxDurationMilliseconds = int64(^uint64(0)>>1) / int64(time.Millisecond)
	if requestedMs > maxDurationMilliseconds {
		return 0, status.Error(codes.InvalidArgument, "max_age_ms is too large")
	}
	if requestedMs == 0 {
		return 15 * time.Second, nil
	}
	return time.Duration(requestedMs) * time.Millisecond, nil
}

func metricFamilies(families map[string]events.MetricFamily) map[string]*pb.MetricFamily {
	result := make(map[string]*pb.MetricFamily, len(families))
	for name, family := range families {
		converted := &pb.MetricFamily{Type: family.Type, Samples: make([]*pb.MetricSample, 0, len(family.Samples))}
		for _, sample := range family.Samples {
			converted.Samples = append(converted.Samples, &pb.MetricSample{
				Value: sample.Value, Labels: sample.Labels, Timestamp: sample.Timestamp,
			})
		}
		result[name] = converted
	}
	return result
}

func (s *Server) UnaryInterceptor(ctx context.Context, req interface{}, info *grpcgo.UnaryServerInfo, handler grpcgo.UnaryHandler) (interface{}, error) {
	if !s.active.Load() {
		return nil, status.Error(codes.Unavailable, "lucario is unavailable")
	}
	return handler(ctx, req)
}
