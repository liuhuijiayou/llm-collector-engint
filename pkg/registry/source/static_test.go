package source

import (
	"context"
	"testing"
	"time"

	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/registry"
)

func TestStaticSource(t *testing.T) {
	engines := []engine.Engine{
		{ID: "e1", Address: "1.2.3.4:80", KVEventEndpoint: "tcp://1.2.3.4:5557"},
		{ID: "e2", Address: "5.6.7.8:80", KVEventEndpoint: "tcp://5.6.7.8:5557"},
	}

	src := NewStaticSource(engines)
	if src.Name() != "static" {
		t.Errorf("expected name 'static', got %q", src.Name())
	}

	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan registry.Event, 10)

	done := make(chan error, 1)
	go func() {
		done <- src.Watch(ctx, events)
	}()

	// Collect events.
	var received []registry.Event
	timeout := time.After(time.Second)
	for i := 0; i < len(engines); i++ {
		select {
		case ev := <-events:
			received = append(received, ev)
		case <-timeout:
			t.Fatal("timed out waiting for events")
		}
	}

	if len(received) != 2 {
		t.Fatalf("expected 2 events, got %d", len(received))
	}
	for i, ev := range received {
		if ev.Type != registry.EventAdd {
			t.Errorf("event %d: expected EventAdd, got %d", i, ev.Type)
		}
		if ev.Engine.ID != engines[i].ID {
			t.Errorf("event %d: expected ID %s, got %s", i, engines[i].ID, ev.Engine.ID)
		}
	}

	// Watch should block until cancelled.
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Watch didn't return after cancel")
	}
}

func TestStaticSourceEmpty(t *testing.T) {
	src := NewStaticSource(nil)
	ctx, cancel := context.WithCancel(context.Background())

	events := make(chan registry.Event, 10)
	done := make(chan error, 1)
	go func() {
		done <- src.Watch(ctx, events)
	}()

	// No events expected.
	time.Sleep(20 * time.Millisecond)
	select {
	case ev := <-events:
		t.Fatalf("unexpected event: %+v", ev)
	default:
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Watch didn't return after cancel")
	}
}
