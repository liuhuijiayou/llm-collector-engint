// Package grpc provides the gRPC server framework.
package grpc

import (
	"context"
	"math"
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
	model := request.GetModel()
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
		item := &pb.EngineMetricsInstance{
			Address: snapshot.Instance.Address,
			Load1:   load1(snapshot.Metrics),
		}
		response.Instances = append(response.Instances, item)
	}
	return response, nil
}

func load1(metrics map[string]events.MetricFamily) *float64 {
	samples := metrics[enginemetrics.LucarioLoad1Metric].Samples
	if len(samples) != 1 {
		return nil
	}
	value := samples[0].Value
	return &value
}

func engineMetricsMaxAge(requestedMs int64) (time.Duration, error) {
	if requestedMs <= 0 {
		return 0, status.Error(codes.InvalidArgument, "max_age_ms must be positive")
	}
	const maxDurationMilliseconds = math.MaxInt64 / int64(time.Millisecond)
	if requestedMs > maxDurationMilliseconds {
		return 0, status.Error(codes.InvalidArgument, "max_age_ms is too large")
	}
	return time.Duration(requestedMs) * time.Millisecond, nil
}

func (s *Server) UnaryInterceptor(ctx context.Context, req interface{}, info *grpcgo.UnaryServerInfo, handler grpcgo.UnaryHandler) (interface{}, error) {
	if !s.active.Load() {
		return nil, status.Error(codes.Unavailable, "lucario is unavailable")
	}
	return handler(ctx, req)
}
