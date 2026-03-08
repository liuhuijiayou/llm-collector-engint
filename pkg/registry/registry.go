// Package registry provides engine discovery and lifecycle management.
package registry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.zoe.im/lucario/pkg/engine"
)

// EventType represents the type of engine event.
type EventType int

const (
	EventAdd    EventType = iota
	EventUpdate
	EventRemove
)

// Event represents an engine lifecycle event from a discovery source.
type Event struct {
	Type   EventType
	Engine engine.Engine
}

// Source provides engine discovery from a specific backend.
type Source interface {
	// Name returns the source identifier.
	Name() string
	// Watch starts watching for engine changes, sending events to the channel.
	// It should block until ctx is cancelled.
	Watch(ctx context.Context, events chan<- Event) error
}

// Option configures a Registry.
type Option func(*Registry)

// WithOnAdd sets a callback invoked when an engine is added.
func WithOnAdd(fn func(e *engine.Engine)) Option {
	return func(r *Registry) { r.onAdd = fn }
}

// WithOnRemove sets a callback invoked when an engine is removed.
func WithOnRemove(fn func(e *engine.Engine)) Option {
	return func(r *Registry) { r.onRemove = fn }
}

// WithLogger sets the logger for the registry.
func WithLogger(logger *slog.Logger) Option {
	return func(r *Registry) { r.logger = logger }
}

// Registry is the central store for engines.
type Registry struct {
	mu      sync.RWMutex
	engines map[string]*engine.Engine

	onAdd    func(e *engine.Engine)
	onRemove func(e *engine.Engine)
	logger   *slog.Logger
}

// NewRegistry creates a new Registry with the given options.
func NewRegistry(opts ...Option) *Registry {
	r := &Registry{
		engines: make(map[string]*engine.Engine),
		logger:  slog.Default(),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// AddSource starts watching a discovery source for engine events.
// It launches a goroutine that processes events until ctx is cancelled.
func (r *Registry) AddSource(ctx context.Context, src Source) {
	events := make(chan Event, 64)

	go func() {
		if err := src.Watch(ctx, events); err != nil {
			r.logger.Error("source watch error", "source", src.Name(), "error", err)
		}
	}()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-events:
				r.handleEvent(ev)
			}
		}
	}()

	r.logger.Info("added engine source", "source", src.Name())
}

// Get returns an engine by ID, or nil if not found.
func (r *Registry) Get(id string) *engine.Engine {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e := r.engines[id]
	if e == nil {
		return nil
	}
	cp := *e
	return &cp
}

// List returns all registered engines.
func (r *Registry) List() []*engine.Engine {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]*engine.Engine, 0, len(r.engines))
	for _, e := range r.engines {
		cp := *e
		result = append(result, &cp)
	}
	return result
}

// ListByModel returns engines serving the given model.
func (r *Registry) ListByModel(model string) []*engine.Engine {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var result []*engine.Engine
	for _, e := range r.engines {
		if e.Model == model {
			cp := *e
			result = append(result, &cp)
		}
	}
	return result
}

func (r *Registry) handleEvent(ev Event) {
	switch ev.Type {
	case EventAdd:
		r.addEngine(ev.Engine)
	case EventUpdate:
		r.updateEngine(ev.Engine)
	case EventRemove:
		r.removeEngine(ev.Engine.ID)
	}
}

func (r *Registry) addEngine(e engine.Engine) {
	r.mu.Lock()
	now := time.Now()
	e.FirstSeen = now
	e.LastUpdated = now
	stored := e
	r.engines[e.ID] = &stored
	r.mu.Unlock()

	r.logger.Info("engine added", "id", e.ID, "address", e.Address, "model", e.Model)
	if r.onAdd != nil {
		r.onAdd(&stored)
	}
}

func (r *Registry) updateEngine(e engine.Engine) {
	r.mu.Lock()
	existing, ok := r.engines[e.ID]
	if !ok {
		// Treat update of unknown engine as add.
		r.mu.Unlock()
		r.addEngine(e)
		return
	}
	existing.Address = e.Address
	existing.Model = e.Model
	existing.Labels = e.Labels
	existing.Status = e.Status
	existing.PodName = e.PodName
	existing.Namespace = e.Namespace
	existing.DC = e.DC
	existing.KVEventEndpoint = e.KVEventEndpoint
	existing.LastUpdated = time.Now()
	r.mu.Unlock()

	r.logger.Info("engine updated", "id", e.ID)
}

func (r *Registry) removeEngine(id string) {
	r.mu.Lock()
	e, ok := r.engines[id]
	if !ok {
		r.mu.Unlock()
		return
	}
	delete(r.engines, id)
	r.mu.Unlock()

	r.logger.Info("engine removed", "id", id)
	if r.onRemove != nil {
		r.onRemove(e)
	}
}
