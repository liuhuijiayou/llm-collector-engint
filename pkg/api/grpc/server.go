// Package grpc provides the gRPC server framework.
package grpc

import (
	"context"
	"log/slog"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/grpc/pb"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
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
	start := time.Now()
	rpcStatus, model := "invalid_argument", ""
	defer func() { recordRPC("GetCurrentEngineMetrics", rpcStatus, model, start) }()
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "model is required")
	}
	model = request.GetModel()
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
	rpcStatus = "ok"
	return response, nil
}

// QueryCacheMatches 查询候选 Worker 的 KV Cache 精准命中情况。
//
// RPC 层只做候选的基本校验与去重：
//   - 丢弃 pod_ip 为空或 rank_id 为负的候选；
//   - 按 (pod_ip, rank_id) 去重，保留首次出现的候选。
//
// 角色过滤交给 Service 层：MatchPrefixByRole 按 role 选择查询的分片
// （PD 或 Prefill；Unspecified 同时查两个分片），候选在分片里找不到对应
// WorkerState 时自然得到 0 命中。candidates 为空时 Service 会枚举该角色
// 分片下全部 worker。
func (s *Server) QueryCacheMatches(_ context.Context, request *pb.QueryCacheMatchesRequest) (*pb.QueryCacheMatchesResponse, error) {
	start := time.Now()
	rpcStatus, model := "invalid_argument", ""
	defer func() { recordRPC("QueryCacheMatches", rpcStatus, model, start) }()
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	model = request.GetModelService()
	if model == "" {
		return nil, status.Error(codes.InvalidArgument, "model_service is required")
	}
	if s.kvcache == nil {
		rpcStatus = "unavailable"
		return &pb.QueryCacheMatchesResponse{
			Status: pb.QueryStatus_QUERY_STATUS_UNAVAILABLE,
			Reason: "kv cache service is not available",
		}, nil
	}

	blockHashes := request.GetBlockHashes()
	candidates := filterCacheCandidates(request.GetCandidates())

	slog.Info("QueryCacheMatches request",
		"model_service", request.GetModelService(),
		"role", request.GetRole().String(),
		"block_hashes", len(blockHashes),
		"candidates_raw", len(request.GetCandidates()),
		"candidates", len(candidates))

	result, err := s.kvcache.MatchPrefixByRole(
		request.GetModelService(),
		toKVScheduleRole(request.GetRole()),
		toPrefixHashes(blockHashes),
		candidates,
	)
	if err != nil {
		rpcStatus = "unavailable"
		slog.Info("QueryCacheMatches response",
			"model_service", request.GetModelService(),
			"status", pb.QueryStatus_QUERY_STATUS_UNAVAILABLE.String(),
			"elapsed", time.Since(start),
			"error", err)
		return &pb.QueryCacheMatchesResponse{
			Status: pb.QueryStatus_QUERY_STATUS_UNAVAILABLE,
			Reason: err.Error(),
		}, nil
	}
	response := toQueryCacheMatchesResponse(result, blockHashes)
	rpcStatus = "ok"
	if response.GetStatus() == pb.QueryStatus_QUERY_STATUS_MISS {
		rpcStatus = "miss"
	}
	slog.Info("QueryCacheMatches response",
		"model_service", request.GetModelService(),
		"status", response.GetStatus().String(),
		"matches", len(response.GetMatches()),
		"elapsed", time.Since(start))
	return response, nil
}

// filterCacheCandidates 在 RPC 层对候选 Worker 做基本校验与去重，结果顺序
// 与输入顺序一致。角色相关的过滤交给 Service 层按分片处理，避免按 pod_ip
// 字符串启发式误判。
func filterCacheCandidates(raw []*pb.CacheCandidate) []kvcache.CacheCandidate {
	seen := make(map[string]struct{}, len(raw))
	result := make([]kvcache.CacheCandidate, 0, len(raw))
	for _, candidate := range raw {
		if candidate == nil {
			continue
		}
		podIP := candidate.GetPodIp()
		rankID := int(candidate.GetRankId())
		if podIP == "" || rankID < 0 {
			continue
		}
		key := podIP + "|" + strconv.Itoa(rankID)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, kvcache.CacheCandidate{
			PodIP:  podIP,
			RankID: rankID,
		})
	}
	return result
}

func toKVScheduleRole(role pb.ScheduleRole) kvcache.ScheduleRole {
	switch role {
	case pb.ScheduleRole_SCHEDULE_ROLE_PD:
		return kvcache.ScheduleRolePD
	case pb.ScheduleRole_SCHEDULE_ROLE_PREFILL:
		return kvcache.ScheduleRolePrefill
	default:
		return kvcache.ScheduleRoleUnspecified
	}
}

func toPrefixHashes(blockHashes []int64) []kvcache.PrefixHash {
	if len(blockHashes) == 0 {
		return nil
	}
	hashes := make([]kvcache.PrefixHash, 0, len(blockHashes))
	for _, hash := range blockHashes {
		hashes = append(hashes, kvcache.PrefixHash(hash))
	}
	return hashes
}

func toQueryCacheMatchesResponse(result kvcache.CacheMatchResult, blockHashes []int64) *pb.QueryCacheMatchesResponse {
	total := int32(len(blockHashes))
	matches := make([]*pb.CacheMatch, 0, len(result.Matches))
	anyHit := false
	for _, match := range result.Matches {
		matched := int32(match.MatchedBlocks)
		if matched <= 0 {
			// 0 命中的候选不返回：调度器只关心有 KV Cache 可用的 worker。
			continue
		}
		anyHit = true
		hitRate := 0.0
		if total > 0 {
			hitRate = float64(matched) / float64(total)
		}
		matches = append(matches, &pb.CacheMatch{
			PodIp:         match.PodIP,
			RankId:        int32(match.RankID),
			MatchedBlocks: matched,
			HitRate:       hitRate,
		})
	}
	response := &pb.QueryCacheMatchesResponse{
		Status:  pb.QueryStatus_QUERY_STATUS_OK,
		Matches: matches,
	}
	if !anyHit {
		response.Status = pb.QueryStatus_QUERY_STATUS_MISS
	}
	return response
}

// recordRPC 上报一次 RPC 的耗时与请求计数。
func recordRPC(rpc, rpcStatus, model string, start time.Time) {
	tags := []perf.Tag{
		{Key: perf.TagRPC, Value: rpc},
		{Key: perf.TagStatus, Value: rpcStatus},
		{Key: perf.TagModel, Value: model},
	}
	perf.Record(perf.MetricRPCCostUS, int(time.Since(start).Microseconds()), tags...)
	perf.Record(perf.MetricRPCCount, 1, tags...)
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
