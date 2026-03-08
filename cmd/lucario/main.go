package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"go.zoe.im/lucario/pkg/api"
	"go.zoe.im/lucario/pkg/consumer"
	"go.zoe.im/lucario/pkg/index"
)

func main() {
	var (
		engines    = flag.String("engines", "", "comma-separated id=endpoint pairs (e.g. engine-0=tcp://host1:5560,engine-1=tcp://host2:5560)")
		listen     = flag.String("listen", ":50051", "gRPC listen address")
		httpListen = flag.String("http-listen", ":8080", "HTTP listen address")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// Parse engine definitions.
	engineDefs, err := parseEngines(*engines)
	if err != nil {
		logger.Error("invalid --engines flag", "error", err)
		os.Exit(1)
	}

	// Set up context with signal handling.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Create the shared index.
	idx := index.New()

	// Create the event handler that bridges consumer events to the index.
	handler := &indexHandler{idx: idx}

	// Start consumers for each engine.
	var wg sync.WaitGroup
	for id, endpoint := range engineDefs {
		c := consumer.NewConsumer(id, endpoint, handler, logger)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := c.Run(ctx); err != nil {
				logger.Error("consumer error", "instance", id, "error", err)
			}
		}(id)
	}

	// Start API servers.
	srv := api.NewServer(idx, logger)

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := srv.StartGRPC(ctx, *listen); err != nil {
			logger.Error("gRPC server error", "error", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("HTTP server listening", "addr", *httpListen)
		httpSrv := &http.Server{Addr: *httpListen, Handler: srv.HTTPHandler()}
		go func() {
			<-ctx.Done()
			logger.Info("HTTP server shutting down")
			httpSrv.Close()
		}()
		if err := httpSrv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
		}
	}()

	logger.Info("lucario started",
		"engines", len(engineDefs),
		"grpc", *listen,
		"http", *httpListen,
	)

	// Wait for shutdown.
	<-ctx.Done()
	logger.Info("shutting down...")
	wg.Wait()
	logger.Info("lucario stopped")
}

func parseEngines(s string) (map[string]string, error) {
	result := make(map[string]string)
	if s == "" {
		return result, nil
	}

	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("invalid engine spec %q: expected id=endpoint", pair)
		}
		result[parts[0]] = parts[1]
	}
	return result, nil
}

// indexHandler bridges consumer events to the index.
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
