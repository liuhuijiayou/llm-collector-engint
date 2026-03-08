// Package api provides gRPC and HTTP servers for the Lucario service.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/index"
	"go.zoe.im/lucario/pkg/metrics"
	"go.zoe.im/lucario/pkg/registry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	pb "go.zoe.im/lucario/pkg/api/pb"
)

// Server implements the Lucario gRPC and HTTP API.
type Server struct {
	pb.UnimplementedLucarioServiceServer
	idx      *index.Index
	registry *registry.Registry
	metrics  *metrics.Metrics
	logger   *slog.Logger
}

// NewServer creates a new API server backed by the given index and registry.
func NewServer(idx *index.Index, reg *registry.Registry, m *metrics.Metrics, logger *slog.Logger) *Server {
	return &Server{
		idx:      idx,
		registry: reg,
		metrics:  m,
		logger:   logger,
	}
}

// MatchPrefix implements the gRPC MatchPrefix RPC.
func (s *Server) MatchPrefix(_ context.Context, req *pb.MatchPrefixRequest) (*pb.MatchPrefixResponse, error) {
	results := s.idx.MatchPrefix(req.BlockHashes, req.Candidates)

	var bestRatio float64
	if len(results) > 0 {
		bestRatio = results[0].MatchRatio
	}
	if s.metrics != nil {
		s.metrics.ObserveMatch(bestRatio)
	}

	resp := &pb.MatchPrefixResponse{
		Results: make([]*pb.MatchResult, len(results)),
	}
	for i, r := range results {
		resp.Results[i] = &pb.MatchResult{
			InstanceId:    r.InstanceID,
			MatchedBlocks: int32(r.MatchedBlocks),
			MatchRatio:    r.MatchRatio,
		}
	}
	return resp, nil
}

// GetInstanceCache implements the gRPC GetInstanceCache RPC.
func (s *Server) GetInstanceCache(_ context.Context, req *pb.GetInstanceCacheRequest) (*pb.GetInstanceCacheResponse, error) {
	stats := s.idx.GetInstanceStats(req.InstanceId)
	if stats == nil {
		return &pb.GetInstanceCacheResponse{
			InstanceId:  req.InstanceId,
			TotalBlocks: 0,
		}, nil
	}
	return &pb.GetInstanceCacheResponse{
		InstanceId:  stats.InstanceID,
		TotalBlocks: int32(stats.TotalBlocks),
	}, nil
}

// ListInstances implements the gRPC ListInstances RPC.
func (s *Server) ListInstances(_ context.Context, _ *pb.ListInstancesRequest) (*pb.ListInstancesResponse, error) {
	stats := s.idx.ListInstances()

	resp := &pb.ListInstancesResponse{
		Instances: make([]*pb.InstanceInfo, len(stats)),
	}
	for i, st := range stats {
		resp.Instances[i] = &pb.InstanceInfo{
			InstanceId:  st.InstanceID,
			TotalBlocks: int32(st.TotalBlocks),
		}
	}
	return resp, nil
}

// ListEngines implements the gRPC ListEngines RPC.
func (s *Server) ListEngines(_ context.Context, req *pb.ListEnginesRequest) (*pb.ListEnginesResponse, error) {
	var engines []*pb.EngineInfo
	if s.registry == nil {
		return &pb.ListEnginesResponse{}, nil
	}

	var list = s.registry.List()
	if req.Model != "" {
		list = s.registry.ListByModel(req.Model)
	}

	for _, e := range list {
		stats := s.idx.GetInstanceStats(e.ID)
		var totalBlocks int32
		if stats != nil {
			totalBlocks = int32(stats.TotalBlocks)
		}
		engines = append(engines, &pb.EngineInfo{
			Id:          e.ID,
			Address:     e.Address,
			Model:       e.Model,
			Status:      string(e.Status),
			TotalBlocks: totalBlocks,
			Labels:      e.Labels,
			PodName:     e.PodName,
			Dc:          e.DC,
		})
	}
	return &pb.ListEnginesResponse{Engines: engines}, nil
}

// GetEngine implements the gRPC GetEngine RPC.
func (s *Server) GetEngine(_ context.Context, req *pb.GetEngineRequest) (*pb.EngineInfo, error) {
	if s.registry == nil {
		return nil, status.Error(codes.NotFound, "registry not configured")
	}

	e := s.registry.Get(req.Id)
	if e == nil {
		return nil, status.Errorf(codes.NotFound, "engine %q not found", req.Id)
	}

	stats := s.idx.GetInstanceStats(e.ID)
	var totalBlocks int32
	if stats != nil {
		totalBlocks = int32(stats.TotalBlocks)
	}

	return &pb.EngineInfo{
		Id:          e.ID,
		Address:     e.Address,
		Model:       e.Model,
		Status:      string(e.Status),
		TotalBlocks: totalBlocks,
		Labels:      e.Labels,
		PodName:     e.PodName,
		Dc:          e.DC,
	}, nil
}

// StartGRPC starts the gRPC server on the given address.
func (s *Server) StartGRPC(ctx context.Context, addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	var opts []grpc.ServerOption
	if s.metrics != nil {
		opts = append(opts, grpc.UnaryInterceptor(s.metrics.UnaryServerInterceptor()))
	}
	grpcServer := grpc.NewServer(opts...)
	pb.RegisterLucarioServiceServer(grpcServer, s)
	reflection.Register(grpcServer)

	s.logger.Info("gRPC server listening", "addr", addr)

	go func() {
		<-ctx.Done()
		s.logger.Info("gRPC server shutting down")
		grpcServer.GracefulStop()
	}()

	return grpcServer.Serve(lis)
}

// HTTP API types for JSON responses.
type httpMatchRequest struct {
	BlockHashes []int64  `json:"block_hashes"`
	Candidates  []string `json:"candidates,omitempty"`
}

type httpMatchResult struct {
	InstanceID    string  `json:"instance_id"`
	MatchedBlocks int     `json:"matched_blocks"`
	MatchRatio    float64 `json:"match_ratio"`
}

type httpInstanceInfo struct {
	InstanceID  string `json:"instance_id"`
	TotalBlocks int    `json:"total_blocks"`
}

type httpEngineInfo struct {
	ID          string            `json:"id"`
	Address     string            `json:"address"`
	Model       string            `json:"model"`
	Status      string            `json:"status"`
	TotalBlocks int               `json:"total_blocks"`
	Labels      map[string]string `json:"labels,omitempty"`
	PodName     string            `json:"pod_name,omitempty"`
	DC          string            `json:"dc,omitempty"`
}

// HTTPHandler returns an http.Handler that serves the Lucario HTTP API.
func (s *Server) HTTPHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/match_prefix", s.httpMatchPrefix)
	mux.HandleFunc("GET /v1/instances", s.httpListInstances)
	mux.HandleFunc("GET /v1/instances/", s.httpGetInstance)
	mux.HandleFunc("GET /v1/engines", s.httpListEngines)
	mux.HandleFunc("GET /v1/engines/model/", s.httpListEnginesByModel)
	mux.HandleFunc("GET /v1/engines/", s.httpGetEngine)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})
	mux.Handle("GET /metrics", promhttp.Handler())

	if s.metrics != nil {
		return s.metrics.HTTPMiddleware(mux)
	}
	return mux
}

func (s *Server) httpMatchPrefix(w http.ResponseWriter, r *http.Request) {
	var req httpMatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	results := s.idx.MatchPrefix(req.BlockHashes, req.Candidates)

	var bestRatio float64
	if len(results) > 0 {
		bestRatio = results[0].MatchRatio
	}
	if s.metrics != nil {
		s.metrics.ObserveMatch(bestRatio)
	}

	out := make([]httpMatchResult, len(results))
	for i, r := range results {
		out[i] = httpMatchResult{
			InstanceID:    r.InstanceID,
			MatchedBlocks: r.MatchedBlocks,
			MatchRatio:    r.MatchRatio,
		}
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{"results": out})
}

func (s *Server) httpListInstances(w http.ResponseWriter, _ *http.Request) {
	stats := s.idx.ListInstances()
	out := make([]httpInstanceInfo, len(stats))
	for i, st := range stats {
		out[i] = httpInstanceInfo{
			InstanceID:  st.InstanceID,
			TotalBlocks: st.TotalBlocks,
		}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"instances": out})
}

func (s *Server) httpGetInstance(w http.ResponseWriter, r *http.Request) {
	instanceID := strings.TrimPrefix(r.URL.Path, "/v1/instances/")
	if instanceID == "" {
		http.Error(w, `{"error":"instance_id required"}`, http.StatusBadRequest)
		return
	}

	stats := s.idx.GetInstanceStats(instanceID)
	if stats == nil {
		writeJSON(w, http.StatusOK, httpInstanceInfo{
			InstanceID:  instanceID,
			TotalBlocks: 0,
		})
		return
	}

	writeJSON(w, http.StatusOK, httpInstanceInfo{
		InstanceID:  stats.InstanceID,
		TotalBlocks: stats.TotalBlocks,
	})
}

func (s *Server) httpListEngines(w http.ResponseWriter, _ *http.Request) {
	if s.registry == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{"engines": []httpEngineInfo{}})
		return
	}
	engines := s.registry.List()
	writeJSON(w, http.StatusOK, map[string]interface{}{"engines": s.enginesResponse(engines)})
}

func (s *Server) httpGetEngine(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/engines/")
	if id == "" {
		http.Error(w, `{"error":"engine id required"}`, http.StatusBadRequest)
		return
	}
	if s.registry == nil {
		http.Error(w, `{"error":"registry not configured"}`, http.StatusNotFound)
		return
	}
	e := s.registry.Get(id)
	if e == nil {
		http.Error(w, `{"error":"engine not found"}`, http.StatusNotFound)
		return
	}
	stats := s.idx.GetInstanceStats(e.ID)
	var totalBlocks int
	if stats != nil {
		totalBlocks = stats.TotalBlocks
	}
	writeJSON(w, http.StatusOK, httpEngineInfo{
		ID:          e.ID,
		Address:     e.Address,
		Model:       e.Model,
		Status:      string(e.Status),
		TotalBlocks: totalBlocks,
		Labels:      e.Labels,
		PodName:     e.PodName,
		DC:          e.DC,
	})
}

func (s *Server) httpListEnginesByModel(w http.ResponseWriter, r *http.Request) {
	model := strings.TrimPrefix(r.URL.Path, "/v1/engines/model/")
	if model == "" {
		http.Error(w, `{"error":"model name required"}`, http.StatusBadRequest)
		return
	}
	if s.registry == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{"engines": []httpEngineInfo{}})
		return
	}
	engines := s.registry.ListByModel(model)
	writeJSON(w, http.StatusOK, map[string]interface{}{"engines": s.enginesResponse(engines)})
}

func (s *Server) enginesResponse(engines []*engine.Engine) []httpEngineInfo {
	out := make([]httpEngineInfo, len(engines))
	for i, e := range engines {
		stats := s.idx.GetInstanceStats(e.ID)
		var totalBlocks int
		if stats != nil {
			totalBlocks = stats.TotalBlocks
		}
		out[i] = httpEngineInfo{
			ID:          e.ID,
			Address:     e.Address,
			Model:       e.Model,
			Status:      string(e.Status),
			TotalBlocks: totalBlocks,
			Labels:      e.Labels,
			PodName:     e.PodName,
			DC:          e.DC,
		}
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
