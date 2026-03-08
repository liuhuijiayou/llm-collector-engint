package integration

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	zmq "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
	"go.zoe.im/lucario/pkg/consumer"
	"go.zoe.im/lucario/pkg/index"
)

// indexHandler bridges consumer events to the index
type indexHandler struct {
	idx *index.Index
}

func (h *indexHandler) OnBlockStored(instanceID string, blockHashes []int64, _ *int64, _ []int, _ int, _ *int, _ string) {
	h.idx.HandleBlockStored(instanceID, blockHashes)
}

func (h *indexHandler) OnBlockRemoved(instanceID string, blockHashes []int64, _ string) {
	h.idx.HandleBlockRemoved(instanceID, blockHashes)
}

func (h *indexHandler) OnAllBlocksCleared(instanceID string) {
	h.idx.HandleAllBlocksCleared(instanceID)
}

func TestE2EZmqConsumerToIndex(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// 1. Start mock SGLang ZMQ PUB
	pub := zmq.NewPub(ctx)
	defer pub.Close()
	endpoint := "tcp://127.0.0.1:25557"
	if err := pub.Listen(endpoint); err != nil {
		t.Fatalf("failed to listen on ZMQ: %v", err)
	}

	// 2. Create index + consumer
	idx := index.New()
	handler := &indexHandler{idx: idx}
	c := consumer.NewConsumer("test-engine", endpoint, handler, logger)

	go func() {
		if err := c.Run(ctx); err != nil {
			t.Logf("consumer stopped: %v", err)
		}
	}()

	// Wait for ZMQ connection
	time.Sleep(300 * time.Millisecond)

	// 3. Publish BlockStored events
	publishEvents(t, pub, 0, []interface{}{
		mkBlockStored([]int64{111}, nil, []int{1, 2, 3, 4}),
		mkBlockStored([]int64{222}, int64Ptr(111), []int{5, 6, 7, 8}),
		mkBlockStored([]int64{333}, int64Ptr(222), []int{9, 10, 11, 12}),
	})

	// Wait for processing
	time.Sleep(300 * time.Millisecond)

	// 4. Verify index state
	stats := idx.GetInstanceStats("test-engine")
	if stats == nil {
		t.Fatal("test-engine not found in index")
	}
	if stats.TotalBlocks != 3 {
		t.Fatalf("expected 3 blocks, got %d", stats.TotalBlocks)
	}

	// 5. MatchPrefix
	results := idx.MatchPrefix([]int64{111, 222, 333, 444}, nil)
	if len(results) != 1 {
		t.Fatalf("expected 1 match result, got %d", len(results))
	}
	if results[0].MatchedBlocks != 3 {
		t.Errorf("expected 3 matched blocks, got %d", results[0].MatchedBlocks)
	}
	t.Logf("MatchPrefix [111,222,333,444] → %d blocks matched (%.0f%%)", results[0].MatchedBlocks, results[0].MatchRatio)

	// 6. Publish BlockRemoved
	publishEvents(t, pub, 1, []interface{}{
		mkBlockRemoved([]int64{333}),
	})
	time.Sleep(300 * time.Millisecond)

	stats = idx.GetInstanceStats("test-engine")
	if stats.TotalBlocks != 2 {
		t.Errorf("expected 2 blocks after remove, got %d", stats.TotalBlocks)
	}

	results = idx.MatchPrefix([]int64{111, 222, 333}, nil)
	if len(results) != 1 || results[0].MatchedBlocks != 2 {
		t.Errorf("expected 2 consecutive matched blocks after removal, got %v", results)
	}

	// 7. Publish AllBlocksCleared
	publishEvents(t, pub, 2, []interface{}{
		mkAllBlocksCleared(),
	})
	time.Sleep(300 * time.Millisecond)

	stats = idx.GetInstanceStats("test-engine")
	if stats != nil {
		t.Errorf("expected nil stats after clear, got %+v", stats)
	}

	t.Log("✅ E2E ZMQ → Consumer → Index pipeline works")
}

func TestE2EFullHTTPStack(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 1. Mock ZMQ PUB
	pub := zmq.NewPub(ctx)
	defer pub.Close()
	endpoint := "tcp://127.0.0.1:25558"
	if err := pub.Listen(endpoint); err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	// 2. Index + consumer
	idx := index.New()
	handler := &indexHandler{idx: idx}
	c := consumer.NewConsumer("engine-1", endpoint, handler, logger)
	go c.Run(ctx)

	// 3. HTTP server
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/match_prefix", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			BlockHashes []int64  `json:"block_hashes"`
			Candidates  []string `json:"candidates,omitempty"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		results := idx.MatchPrefix(req.BlockHashes, req.Candidates)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"results": results})
	})
	mux.HandleFunc("GET /v1/instances", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{"instances": idx.ListInstances()})
	})

	srv := &http.Server{Addr: "127.0.0.1:28080", Handler: mux}
	go srv.ListenAndServe()
	defer srv.Close()

	time.Sleep(300 * time.Millisecond)

	// 4. Publish events
	publishEvents(t, pub, 0, []interface{}{
		mkBlockStored([]int64{1001}, nil, []int{10, 20}),
		mkBlockStored([]int64{1002}, int64Ptr(1001), []int{30, 40}),
	})
	time.Sleep(300 * time.Millisecond)

	// 5. GET /v1/instances
	resp, err := http.Get("http://127.0.0.1:28080/v1/instances")
	if err != nil {
		t.Fatalf("GET /v1/instances: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	t.Logf("GET /v1/instances → %s", string(body))

	if !strings.Contains(string(body), "engine-1") {
		t.Error("expected engine-1 in response")
	}

	// 6. POST /v1/match_prefix
	matchBody := `{"block_hashes":[1001,1002,9999]}`
	resp, err = http.Post("http://127.0.0.1:28080/v1/match_prefix", "application/json", strings.NewReader(matchBody))
	if err != nil {
		t.Fatalf("POST /v1/match_prefix: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	t.Logf("POST /v1/match_prefix → %s", string(body))

	var matchResp struct {
		Results []struct {
			InstanceID    string  `json:"InstanceID"`
			MatchedBlocks int     `json:"MatchedBlocks"`
			MatchRatio    float64 `json:"MatchRatio"`
		} `json:"results"`
	}
	json.Unmarshal(body, &matchResp)
	if len(matchResp.Results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(matchResp.Results))
	}
	if matchResp.Results[0].MatchedBlocks != 2 {
		t.Errorf("expected 2 matched blocks, got %d", matchResp.Results[0].MatchedBlocks)
	}

	t.Log("✅ E2E ZMQ → Consumer → Index → HTTP API pipeline works")
}

// --- Helpers ---

func publishEvents(t *testing.T, pub zmq.Socket, seq uint64, events []interface{}) {
	t.Helper()
	batch := []interface{}{
		float64(time.Now().Unix()),
		events,
		nil,
	}
	payload, err := msgpack.Marshal(batch)
	if err != nil {
		t.Fatalf("msgpack marshal: %v", err)
	}
	seqBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(seqBytes, seq)

	msg := zmq.NewMsgFrom([]byte(""), seqBytes, payload)
	if err := pub.Send(msg); err != nil {
		t.Fatalf("zmq send: %v", err)
	}
}

func mkBlockStored(hashes []int64, parentHash *int64, tokenIDs []int) interface{} {
	var parent interface{} = nil
	if parentHash != nil {
		parent = *parentHash
	}
	tids := make([]interface{}, len(tokenIDs))
	for i, v := range tokenIDs {
		tids[i] = v
	}
	hs := make([]interface{}, len(hashes))
	for i, v := range hashes {
		hs[i] = v
	}
	return []interface{}{"BlockStored", []interface{}{hs, parent, tids, len(tokenIDs), nil, "GPU"}}
}

func mkBlockRemoved(hashes []int64) interface{} {
	hs := make([]interface{}, len(hashes))
	for i, v := range hashes {
		hs[i] = v
	}
	return []interface{}{"BlockRemoved", []interface{}{hs, "GPU"}}
}

func mkAllBlocksCleared() interface{} {
	return []interface{}{"AllBlocksCleared", []interface{}{}}
}

func int64Ptr(v int64) *int64 { return &v }
