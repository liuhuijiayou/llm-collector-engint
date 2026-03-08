package registry

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.zoe.im/lucario/pkg/engine"
)

// testSource is a source that sends events from a provided slice, then blocks.
type testSource struct {
	name   string
	events []Event
}

func (s *testSource) Name() string { return s.name }

func (s *testSource) Watch(ctx context.Context, events chan<- Event) error {
	for _, ev := range s.events {
		select {
		case events <- ev:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestRegistryAddAndGet(t *testing.T) {
	reg := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name: "test",
		events: []Event{
			{Type: EventAdd, Engine: engine.Engine{ID: "e1", Address: "1.2.3.4:80", Model: "llama"}},
			{Type: EventAdd, Engine: engine.Engine{ID: "e2", Address: "5.6.7.8:80", Model: "gpt"}},
		},
	}

	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	e := reg.Get("e1")
	if e == nil {
		t.Fatal("expected to find engine e1")
	}
	if e.Model != "llama" {
		t.Errorf("expected model llama, got %s", e.Model)
	}

	e2 := reg.Get("e2")
	if e2 == nil {
		t.Fatal("expected to find engine e2")
	}
	if e2.Address != "5.6.7.8:80" {
		t.Errorf("expected address 5.6.7.8:80, got %s", e2.Address)
	}

	if reg.Get("nonexistent") != nil {
		t.Error("expected nil for nonexistent engine")
	}
}

func TestRegistryList(t *testing.T) {
	reg := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name: "test",
		events: []Event{
			{Type: EventAdd, Engine: engine.Engine{ID: "a", Model: "llama"}},
			{Type: EventAdd, Engine: engine.Engine{ID: "b", Model: "llama"}},
			{Type: EventAdd, Engine: engine.Engine{ID: "c", Model: "gpt"}},
		},
	}

	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	all := reg.List()
	if len(all) != 3 {
		t.Fatalf("expected 3 engines, got %d", len(all))
	}

	llama := reg.ListByModel("llama")
	if len(llama) != 2 {
		t.Fatalf("expected 2 llama engines, got %d", len(llama))
	}

	gpt := reg.ListByModel("gpt")
	if len(gpt) != 1 {
		t.Fatalf("expected 1 gpt engine, got %d", len(gpt))
	}

	empty := reg.ListByModel("nonexistent")
	if len(empty) != 0 {
		t.Fatalf("expected 0 engines for unknown model, got %d", len(empty))
	}
}

func TestRegistryRemove(t *testing.T) {
	var removed []string
	var mu sync.Mutex

	reg := NewRegistry(
		WithOnRemove(func(e *engine.Engine) {
			mu.Lock()
			removed = append(removed, e.ID)
			mu.Unlock()
		}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name: "test",
		events: []Event{
			{Type: EventAdd, Engine: engine.Engine{ID: "e1", Model: "m"}},
			{Type: EventAdd, Engine: engine.Engine{ID: "e2", Model: "m"}},
			{Type: EventRemove, Engine: engine.Engine{ID: "e1"}},
		},
	}

	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	if reg.Get("e1") != nil {
		t.Error("expected e1 to be removed")
	}
	if reg.Get("e2") == nil {
		t.Error("expected e2 to still exist")
	}

	mu.Lock()
	if len(removed) != 1 || removed[0] != "e1" {
		t.Errorf("expected onRemove called for e1, got %v", removed)
	}
	mu.Unlock()
}

func TestRegistryUpdate(t *testing.T) {
	reg := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name: "test",
		events: []Event{
			{Type: EventAdd, Engine: engine.Engine{ID: "e1", Model: "v1", Address: "old"}},
			{Type: EventUpdate, Engine: engine.Engine{ID: "e1", Model: "v2", Address: "new"}},
		},
	}

	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	e := reg.Get("e1")
	if e == nil {
		t.Fatal("expected to find engine e1")
	}
	if e.Model != "v2" {
		t.Errorf("expected model v2, got %s", e.Model)
	}
	if e.Address != "new" {
		t.Errorf("expected address new, got %s", e.Address)
	}
}

func TestRegistryCallbacks(t *testing.T) {
	var added []string
	var mu sync.Mutex

	reg := NewRegistry(
		WithOnAdd(func(e *engine.Engine) {
			mu.Lock()
			added = append(added, e.ID)
			mu.Unlock()
		}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name: "test",
		events: []Event{
			{Type: EventAdd, Engine: engine.Engine{ID: "x"}},
			{Type: EventAdd, Engine: engine.Engine{ID: "y"}},
		},
	}

	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	if len(added) != 2 {
		t.Errorf("expected 2 onAdd calls, got %d", len(added))
	}
	mu.Unlock()
}

func TestRegistryMultipleSources(t *testing.T) {
	reg := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src1 := &testSource{
		name:   "s1",
		events: []Event{{Type: EventAdd, Engine: engine.Engine{ID: "from-s1"}}},
	}
	src2 := &testSource{
		name:   "s2",
		events: []Event{{Type: EventAdd, Engine: engine.Engine{ID: "from-s2"}}},
	}

	reg.AddSource(ctx, src1)
	reg.AddSource(ctx, src2)
	time.Sleep(50 * time.Millisecond)

	if reg.Get("from-s1") == nil {
		t.Error("expected engine from s1")
	}
	if reg.Get("from-s2") == nil {
		t.Error("expected engine from s2")
	}
}

func TestRegistryGetReturnsCopy(t *testing.T) {
	reg := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := &testSource{
		name:   "test",
		events: []Event{{Type: EventAdd, Engine: engine.Engine{ID: "e1", Model: "orig"}}},
	}
	reg.AddSource(ctx, src)
	time.Sleep(50 * time.Millisecond)

	e := reg.Get("e1")
	e.Model = "mutated"

	// Original should be unchanged.
	e2 := reg.Get("e1")
	if e2.Model != "orig" {
		t.Errorf("expected original model, got %s", e2.Model)
	}
}
