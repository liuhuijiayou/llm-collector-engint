package grpc

import (
	"context"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/grpc/pb"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestListCacheBlocksRequestValidation(t *testing.T) {
	server := NewServer()
	rank := int32(0)
	for _, request := range []*pb.ListCacheBlocksRequest{
		nil,
		{ModelService: ""},
		{ModelService: "model-a", Role: pb.ScheduleRole_SCHEDULE_ROLE_UNSPECIFIED},
		// rank_id 指定但 pod_ip 缺失：InvalidArgument。
		{ModelService: "model-a", Role: pb.ScheduleRole_SCHEDULE_ROLE_PD, RankId: &rank},
	} {
		_, err := server.ListCacheBlocks(context.TODO(), request)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("ListCacheBlocks(%v) error = %v, want InvalidArgument", request, err)
		}
	}
}

func TestListCacheBlocksUnavailableWhenNoService(t *testing.T) {
	server := NewServer()
	response, err := server.ListCacheBlocks(context.TODO(), &pb.ListCacheBlocksRequest{
		ModelService: "model-a",
		Role:         pb.ScheduleRole_SCHEDULE_ROLE_PD,
	})
	if err != nil {
		t.Fatalf("error = %v, want nil", err)
	}
	if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_UNAVAILABLE {
		t.Fatalf("status = %v, want UNAVAILABLE", response.GetStatus())
	}
}

func TestListCacheBlocksMissWhenModelNotFound(t *testing.T) {
	server := NewServer()
	server.SetServices(kvcache.New(nil), nil)
	response, err := server.ListCacheBlocks(context.TODO(), &pb.ListCacheBlocksRequest{
		ModelService: "missing",
		Role:         pb.ScheduleRole_SCHEDULE_ROLE_PD,
	})
	if err != nil {
		t.Fatalf("error = %v, want nil", err)
	}
	if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_MISS {
		t.Fatalf("status = %v, want MISS", response.GetStatus())
	}
	if response.GetReason() == "" {
		t.Fatalf("reason = %q, want non-empty", response.GetReason())
	}
}

func TestToListCacheBlocksResponse(t *testing.T) {
	t.Run("empty result yields MISS", func(t *testing.T) {
		response := toListCacheBlocksResponse(kvcache.BlockQueryResult{})
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_MISS {
			t.Fatalf("status = %v, want MISS", response.GetStatus())
		}
		if response.GetReturnedBlocks() != 0 || len(response.GetWorkers()) != 0 {
			t.Fatalf("response = %+v, want empty", response)
		}
	})

	t.Run("maps workers and block details", func(t *testing.T) {
		parent := kvcache.PrefixHash(100)
		updatedAt := time.Unix(1700000000, 0)
		result := kvcache.BlockQueryResult{
			ReturnedBlocks: 2,
			Workers: []kvcache.WorkerBlocks{
				{
					Worker:      kvcache.WorkerKey{PodIP: "engine-a", RankID: 0},
					TotalBlocks: 2,
					Blocks: []kvcache.BlockDetail{
						{Hash: 101, ParentHash: &parent, Media: []string{"GPU"}, UpdatedAt: updatedAt},
						{Hash: 102, ParentHash: nil, Media: []string{"CPU", "GPU"}, UpdatedAt: updatedAt},
					},
				},
			},
		}
		response := toListCacheBlocksResponse(result)
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_OK {
			t.Fatalf("status = %v, want OK", response.GetStatus())
		}
		if response.GetReturnedBlocks() != 2 {
			t.Fatalf("returned_blocks = %d, want 2", response.GetReturnedBlocks())
		}
		if len(response.GetWorkers()) != 1 {
			t.Fatalf("workers = %d, want 1", len(response.GetWorkers()))
		}
		w := response.GetWorkers()[0]
		if w.GetPodIp() != "engine-a" || w.GetRankId() != 0 || w.GetTotalBlocks() != 2 {
			t.Fatalf("worker = %+v, want engine-a/0/2", w)
		}
		if len(w.GetBlocks()) != 2 {
			t.Fatalf("blocks = %d, want 2", len(w.GetBlocks()))
		}
		b0 := w.GetBlocks()[0]
		if b0.GetBlockHash() != 101 || b0.ParentHash == nil || *b0.ParentHash != 100 {
			t.Fatalf("block 0 = %+v, want hash=101 parent=100", b0)
		}
		if b0.GetUpdatedAtMs() != updatedAt.UnixMilli() {
			t.Fatalf("block 0 updated_at_ms = %d, want %d", b0.GetUpdatedAtMs(), updatedAt.UnixMilli())
		}
		b1 := w.GetBlocks()[1]
		if b1.GetBlockHash() != 102 || b1.ParentHash != nil {
			t.Fatalf("block 1 = %+v, want hash=102 parent=nil", b1)
		}
		// media 已升序。
		if got := b1.GetMedia(); len(got) != 2 || got[0] != "CPU" || got[1] != "GPU" {
			t.Fatalf("block 1 media = %v, want [CPU GPU]", got)
		}
	})
}
