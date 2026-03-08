// Package api provides gRPC and HTTP servers for the Lucario service.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"

	"go.zoe.im/lucario/pkg/index"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "go.zoe.im/lucario/pkg/api/pb"
)

// Server implements the Lucario gRPC and HTTP API.
type Server struct {
	pb.UnimplementedLucarioServiceServer
	idx    *index.Index
	logger *slog.Logger
}

// NewServer creates a new API server backed by the given index.
func NewServer(idx *index.Index, logger *slog.Logger) *Server {
	return &Server{
		idx:    idx,
		logger: logger,
	}
}

// MatchPrefix implements the gRPC MatchPrefix RPC.
func (s *Server) MatchPrefix(_ context.Context, req *pb.MatchPrefixRequest) (*pb.MatchPrefixResponse, error) {
	results := s.idx.MatchPrefix(req.BlockHashes, req.Candidates)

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

// StartGRPC starts the gRPC server on the given address.
func (s *Server) StartGRPC(ctx context.Context, addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer()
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

// HTTPHandler returns an http.Handler that serves the Lucario HTTP API.
func (s *Server) HTTPHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/match_prefix", s.httpMatchPrefix)
	mux.HandleFunc("GET /v1/instances", s.httpListInstances)
	mux.HandleFunc("GET /v1/instances/", s.httpGetInstance)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	return mux
}

func (s *Server) httpMatchPrefix(w http.ResponseWriter, r *http.Request) {
	var req httpMatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	results := s.idx.MatchPrefix(req.BlockHashes, req.Candidates)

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
	// Extract instance ID from path: /v1/instances/{id}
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

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
