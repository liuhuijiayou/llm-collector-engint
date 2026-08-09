package grpc

import (
	"context"
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/grpc/pb"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestQueryCacheMatchesRequestValidation(t *testing.T) {
	server := NewServer()
	for _, request := range []*pb.QueryCacheMatchesRequest{
		nil,
		{ModelService: ""},
		{ModelService: "model-a", RequestId: "req-1"},
	} {
		_, err := server.QueryCacheMatches(context.TODO(), request)
		if request == nil || request.GetModelService() == "" {
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("QueryCacheMatches(%v) error = %v, want InvalidArgument", request, err)
			}
			continue
		}
		// model_service 非空但 kvcache 未注入，应返回 UNAVAILABLE 而非错误。
		response, err := server.QueryCacheMatches(context.TODO(), request)
		if err != nil {
			t.Fatalf("QueryCacheMatches(%v) error = %v, want nil", request, err)
		}
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_UNAVAILABLE {
			t.Fatalf("QueryCacheMatches(%v) status = %v, want UNAVAILABLE", request, response.GetStatus())
		}
	}
}

func TestQueryCacheMatchesReturnsUnavailableWhenModelNotFound(t *testing.T) {
	server := NewServer()
	server.SetServices(kvcache.New(nil), nil)
	response, err := server.QueryCacheMatches(context.TODO(), &pb.QueryCacheMatchesRequest{
		ModelService: "model-a",
		RequestId:    "req-1",
		Role:         pb.ScheduleRole_SCHEDULE_ROLE_PD,
		BlockHashes:  []int64{1, 2, 3},
		Candidates: []*pb.CacheCandidate{
			{PodIp: "worker-0", RankId: 0},
		},
	})
	if err != nil {
		t.Fatalf("QueryCacheMatches error = %v, want nil", err)
	}
	// 模型不存在 → Service 返回 ErrModelNotFound → gRPC 返回 UNAVAILABLE。
	if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_UNAVAILABLE {
		t.Fatalf("status = %v, want UNAVAILABLE", response.GetStatus())
	}
	if response.GetReason() == "" {
		t.Fatalf("reason = %q, want non-empty", response.GetReason())
	}
}

func TestFilterCacheCandidates(t *testing.T) {
	for _, test := range []struct {
		name      string
		raw       []*pb.CacheCandidate
		wantNames []string
	}{
		{
			name: "keeps all valid candidates regardless of role",
			raw: []*pb.CacheCandidate{
				{PodIp: "worker-0", RankId: 0},
				{PodIp: "worker-prefill-0", RankId: 0},
				{PodIp: "worker-decode-0", RankId: 0},
			},
			wantNames: []string{"worker-0", "worker-prefill-0", "worker-decode-0"},
		},
		{
			name: "drops empty pod_ip or negative rank_id",
			raw: []*pb.CacheCandidate{
				{PodIp: "", RankId: 0},
				{PodIp: "worker-0", RankId: -1},
				{PodIp: "worker-1", RankId: 1},
				nil,
			},
			wantNames: []string{"worker-1"},
		},
		{
			name: "deduplicates by (pod_ip, rank_id) preserving first occurrence",
			raw: []*pb.CacheCandidate{
				{PodIp: "worker-0", RankId: 0},
				{PodIp: "worker-0", RankId: 0},
				{PodIp: "worker-1", RankId: 0},
			},
			wantNames: []string{"worker-0", "worker-1"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := filterCacheCandidates(test.raw)
			if len(got) != len(test.wantNames) {
				t.Fatalf("filterCacheCandidates got %d candidates, want %d (%+v)", len(got), len(test.wantNames), got)
			}
			for index, want := range test.wantNames {
				if got[index].PodIP != want {
					t.Errorf("candidate[%d] = %q, want %q", index, got[index].PodIP, want)
				}
			}
		})
	}
}

func TestToKVScheduleRole(t *testing.T) {
	for _, test := range []struct {
		input pb.ScheduleRole
		want  kvcache.ScheduleRole
	}{
		{pb.ScheduleRole_SCHEDULE_ROLE_UNSPECIFIED, kvcache.ScheduleRoleUnspecified},
		{pb.ScheduleRole_SCHEDULE_ROLE_PD, kvcache.ScheduleRolePD},
		{pb.ScheduleRole_SCHEDULE_ROLE_PREFILL, kvcache.ScheduleRolePrefill},
	} {
		got := toKVScheduleRole(test.input)
		if got != test.want {
			t.Errorf("toKVScheduleRole(%v) = %v, want %v", test.input, got, test.want)
		}
	}
}

func TestToPrefixHashes(t *testing.T) {
	if got := toPrefixHashes(nil); got != nil {
		t.Fatalf("toPrefixHashes(nil) = %+v, want nil", got)
	}
	got := toPrefixHashes([]int64{1, 2, 3})
	want := []kvcache.PrefixHash{1, 2, 3}
	if len(got) != len(want) {
		t.Fatalf("toPrefixHashes length = %d, want %d", len(got), len(want))
	}
	for index, value := range want {
		if got[index] != value {
			t.Errorf("toPrefixHashes[%d] = %v, want %v", index, got[index], value)
		}
	}
}

func TestToQueryCacheMatchesResponse(t *testing.T) {
	t.Run("empty matches yields MISS", func(t *testing.T) {
		response := toQueryCacheMatchesResponse(kvcache.CacheMatchResult{}, []int64{1, 2})
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_MISS {
			t.Fatalf("status = %v, want MISS", response.GetStatus())
		}
		if len(response.GetMatches()) != 0 {
			t.Fatalf("matches = %v, want empty", response.GetMatches())
		}
	})

	t.Run("all-zero matches yields MISS and filters zero-hit entries", func(t *testing.T) {
		result := kvcache.CacheMatchResult{Matches: []kvcache.CacheMatch{
			{PodIP: "worker-0", RankID: 0, MatchedBlocks: 0},
			{PodIP: "worker-1", RankID: 0, MatchedBlocks: 0},
		}}
		response := toQueryCacheMatchesResponse(result, []int64{1, 2, 3})
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_MISS {
			t.Fatalf("status = %v, want MISS", response.GetStatus())
		}
		if len(response.GetMatches()) != 0 {
			t.Fatalf("matches = %v, want empty after filtering zero-hit entries", response.GetMatches())
		}
	})

	t.Run("any hit yields OK with hit rate and filters zero-hit entries", func(t *testing.T) {
		result := kvcache.CacheMatchResult{Matches: []kvcache.CacheMatch{
			{PodIP: "worker-0", RankID: 0, MatchedBlocks: 2},
			{PodIP: "worker-1", RankID: 0, MatchedBlocks: 0},
		}}
		response := toQueryCacheMatchesResponse(result, []int64{1, 2, 3, 4})
		if response.GetStatus() != pb.QueryStatus_QUERY_STATUS_OK {
			t.Fatalf("status = %v, want OK", response.GetStatus())
		}
		if len(response.GetMatches()) != 1 {
			t.Fatalf("matches = %d, want 1 after filtering zero-hit entry", len(response.GetMatches()))
		}
		if response.GetMatches()[0].GetMatchedBlocks() != 2 || response.GetMatches()[0].GetHitRate() != 0.5 {
			t.Errorf("first match = %+v, want 2 blocks / 0.5 hit rate", response.GetMatches()[0])
		}
	})
}
