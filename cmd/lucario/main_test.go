package main

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPServerTimeouts(t *testing.T) {
	server := newHTTPServer(http.NotFoundHandler())
	if server.ReadHeaderTimeout != 5*time.Second || server.IdleTimeout != time.Minute || shutdownTimeout != 10*time.Second || startupTimeout != time.Minute {
		t.Fatalf("HTTP timeouts = %s, %s", server.ReadHeaderTimeout, server.IdleTimeout)
	}
}

func TestWaitForServing(t *testing.T) {
	if kessDone, err := waitForServing(context.Background(), func() bool { return false }, make(chan error), make(chan error), make(chan error)); err != nil || kessDone {
		t.Fatalf("registered KESS serving = %v, %v", kessDone, err)
	}

	httpDone := make(chan error, 1)
	httpDone <- errors.New("failed")
	if _, err := waitForServing(context.Background(), func() bool { return true }, httpDone, make(chan error), make(chan error)); err == nil {
		t.Fatal("HTTP startup failure was ignored")
	}

	consumerDone := make(chan error, 1)
	consumerDone <- errors.New("failed")
	if _, err := waitForServing(context.Background(), func() bool { return true }, make(chan error), consumerDone, make(chan error)); err == nil {
		t.Fatal("Kafka startup failure was ignored")
	}

	kessDone := make(chan error, 1)
	kessDone <- errors.New("failed")
	if done, err := waitForServing(context.Background(), func() bool { return true }, make(chan error), make(chan error), kessDone); err == nil || !done {
		t.Fatalf("KESS startup failure = %v, %v", done, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := waitForServing(ctx, func() bool { return true }, make(chan error), make(chan error), make(chan error)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("startup timeout = %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := waitForServing(canceled, func() bool { return true }, make(chan error), make(chan error), make(chan error)); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup cancellation = %v", err)
	}
}

func TestWaitForRecoveryReady(t *testing.T) {
	newChannels := func() (chan error, chan struct{}, chan error, chan error, chan error, chan error) {
		return make(chan error, 1), make(chan struct{}, 1), make(chan error, 1),
			make(chan error, 1), make(chan error, 1), make(chan error, 1)
	}

	t.Run("catch-up complete", func(t *testing.T) {
		catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone := newChannels()
		catchUp <- nil
		gotKESSDone, gotElectorDone, err := waitForRecoveryReady(
			context.Background(), catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone)
		if err != nil || gotKESSDone || gotElectorDone {
			t.Fatalf("waitForRecoveryReady() = %v, %v, %v", gotKESSDone, gotElectorDone, err)
		}
	})

	t.Run("catch-up failure", func(t *testing.T) {
		catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone := newChannels()
		want := errors.New("catch-up failed")
		catchUp <- want
		_, _, err := waitForRecoveryReady(
			context.Background(), catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone)
		if !errors.Is(err, want) {
			t.Fatalf("catch-up error = %v, want %v", err, want)
		}
	})

	t.Run("leader lost", func(t *testing.T) {
		catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone := newChannels()
		leaderLost <- struct{}{}
		_, _, err := waitForRecoveryReady(
			context.Background(), catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone)
		if err == nil || !strings.Contains(err.Error(), "leader lease lost") {
			t.Fatalf("leader loss error = %v", err)
		}
	})

	t.Run("component failures", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			signal          func(httpDone, consumerDone, kessDone, electorDone chan error)
			wantKESSDone    bool
			wantElectorDone bool
		}{
			{"HTTP", func(httpDone, _, _, _ chan error) { httpDone <- errors.New("failed") }, false, false},
			{"Kafka", func(_, consumerDone, _, _ chan error) { consumerDone <- errors.New("failed") }, false, false},
			{"KESS", func(_, _, kessDone, _ chan error) { kessDone <- errors.New("failed") }, true, false},
			{"elector", func(_, _, _, electorDone chan error) { electorDone <- errors.New("failed") }, false, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone := newChannels()
				tc.signal(httpDone, consumerDone, kessDone, electorDone)
				gotKESSDone, gotElectorDone, err := waitForRecoveryReady(
					context.Background(), catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone)
				if err == nil || gotKESSDone != tc.wantKESSDone || gotElectorDone != tc.wantElectorDone {
					t.Fatalf("component failure = %v, %v, %v", gotKESSDone, gotElectorDone, err)
				}
			})
		}
	})

	t.Run("context canceled", func(t *testing.T) {
		catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone := newChannels()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := waitForRecoveryReady(ctx, catchUp, leaderLost, httpDone, consumerDone, kessDone, electorDone)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation error = %v", err)
		}
	})
}

func TestShutdownKESSFinalUnregisterWinsStartupRace(t *testing.T) {
	startDone := make(chan error, 1)
	stopped := make(chan struct{})
	var online atomic.Bool
	var unregisters atomic.Int32
	go func() {
		<-stopped
		online.Store(true)
		startDone <- nil
	}()
	shutdownKESS(context.Background(), startDone, false, func() error {
		unregisters.Add(1)
		online.Store(false)
		return nil
	}, func() { close(stopped) }, func() {})
	if online.Load() {
		t.Fatal("KESS remained online after shutdown")
	}
	if got := unregisters.Load(); got != 2 {
		t.Fatalf("unregister calls = %d, want 2", got)
	}
}

func TestShutdownKESSTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	block := make(chan struct{})
	defer close(block)
	var forced atomic.Bool
	shutdownKESS(ctx, make(chan error), false, func() error {
		<-block
		return nil
	}, func() {}, func() { forced.Store(true) })
	if ctx.Err() == nil || !forced.Load() {
		t.Fatal("KESS shutdown did not force stop at timeout")
	}
}

func TestLeaderActiveChecksDeadline(t *testing.T) {
	var deadline atomic.Pointer[time.Time]
	if leaderActive(&deadline) {
		t.Fatal("missing leader deadline is active")
	}
	future := time.Now().Add(time.Hour)
	deadline.Store(&future)
	if !leaderActive(&deadline) {
		t.Fatal("future leader deadline is inactive")
	}
	expired := time.Now().Add(-time.Hour)
	deadline.Store(&expired)
	if leaderActive(&deadline) {
		t.Fatal("expired leader deadline is active")
	}
}

func TestLogFilename(t *testing.T) {
	filename, err := logFilename("lucario-0")
	if err != nil || !strings.HasSuffix(filename, "/lucario-0/lucario.log") {
		t.Fatalf("logFilename(valid) = %q, %v", filename, err)
	}
	for _, pod := range []string{"", ".", "..", "namespace/pod", `namespace\pod`} {
		if _, err := logFilename(pod); err == nil {
			t.Fatalf("logFilename(%q) succeeded", pod)
		}
	}
}

func TestConsumerGroup(t *testing.T) {
	group, err := consumerGroup("Lucario", "HB1AZ1", "PROD")
	if err != nil || group != "lucario-hb1az1-prod-kv-leader" {
		t.Fatalf("consumerGroup() = %q, %v", group, err)
	}
	for _, test := range []struct {
		values  [3]string
		wantErr string
	}{
		{[3]string{"", "", ""}, "KWS_SERVICE_NAME is required"},
		{[3]string{"lucario", "", ""}, "KWS_SERVICE_PAZ is required"},
		{[3]string{"lucario", "HB1AZ1", ""}, "KWS_SERVICE_STAGE is required"},
	} {
		if _, err := consumerGroup(test.values[0], test.values[1], test.values[2]); err == nil || err.Error() != test.wantErr {
			t.Fatalf("consumerGroup(%q) error = %v, want %q", test.values, err, test.wantErr)
		}
	}
}
