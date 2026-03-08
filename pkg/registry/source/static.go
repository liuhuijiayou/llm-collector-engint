// Package source provides engine discovery source implementations.
package source

import (
	"context"

	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/registry"
)

// StaticSource provides a fixed set of engines configured at startup.
type StaticSource struct {
	engines []engine.Engine
}

// NewStaticSource creates a source from a fixed list of engines.
func NewStaticSource(engines []engine.Engine) *StaticSource {
	return &StaticSource{engines: engines}
}

func (s *StaticSource) Name() string { return "static" }

// Watch sends all engines as EventAdd, then blocks until ctx is cancelled.
func (s *StaticSource) Watch(ctx context.Context, events chan<- registry.Event) error {
	for _, e := range s.engines {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case events <- registry.Event{Type: registry.EventAdd, Engine: e}:
		}
	}

	<-ctx.Done()
	return ctx.Err()
}
