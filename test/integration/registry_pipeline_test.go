package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/index"
	"go.zoe.im/lucario/pkg/registry"
	"go.zoe.im/lucario/pkg/registry/source"
)

func TestRegistryWithIndex(t *testing.T) {
	idx := index.New()
	var mu sync.Mutex
	addedEngines := map[string]bool{}
	removedEngines := map[string]bool{}

	reg := registry.NewRegistry(
		registry.WithOnAdd(func(e *engine.Engine) {
			mu.Lock()
			addedEngines[e.ID] = true
			mu.Unlock()
		}),
		registry.WithOnRemove(func(e *engine.Engine) {
			mu.Lock()
			removedEngines[e.ID] = true
			mu.Unlock()
			// Clean up index on engine removal
			idx.HandleAllBlocksCleared(e.ID)
		}),
	)

	engines := []engine.Engine{
		{
			ID:              "engine-1",
			Address:         "10.0.0.1:8000",
			Model:           "llama-3",
			KVEventEndpoint: "tcp://10.0.0.1:5557",
			Status:          engine.EngineStatusHealthy,
		},
		{
			ID:              "engine-2",
			Address:         "10.0.0.2:8000",
			Model:           "llama-3",
			KVEventEndpoint: "tcp://10.0.0.2:5557",
			Status:          engine.EngineStatusHealthy,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := source.NewStaticSource(engines)
	reg.AddSource(ctx, src)

	// Wait for events to propagate
	time.Sleep(50 * time.Millisecond)

	// Verify engines in registry
	all := reg.List()
	if len(all) != 2 {
		t.Fatalf("expected 2 engines, got %d", len(all))
	}

	mu.Lock()
	if !addedEngines["engine-1"] || !addedEngines["engine-2"] {
		t.Error("onAdd callback not fired for all engines")
	}
	mu.Unlock()

	// Verify ListByModel
	llama := reg.ListByModel("llama-3")
	if len(llama) != 2 {
		t.Fatalf("expected 2 llama-3 engines, got %d", len(llama))
	}

	// Simulate KV cache events
	idx.HandleBlockStored("engine-1", []int64{100, 200, 300})
	idx.HandleBlockStored("engine-2", []int64{100, 200, 400})

	// Query
	results := idx.MatchPrefix([]int64{100, 200, 300}, nil)
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	if results[0].InstanceID != "engine-1" || results[0].MatchedBlocks != 3 {
		t.Errorf("expected engine-1 with 3 blocks, got %s with %d", results[0].InstanceID, results[0].MatchedBlocks)
	}

	// Verify GetInstanceStats
	stats := idx.GetInstanceStats("engine-1")
	if stats == nil || stats.TotalBlocks != 3 {
		t.Errorf("expected 3 total blocks for engine-1")
	}
}
