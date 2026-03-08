package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.zoe.im/lucario/pkg/api"
	"go.zoe.im/lucario/pkg/consumer"
	"go.zoe.im/lucario/pkg/engine"
	"go.zoe.im/lucario/pkg/healthcheck"
	"go.zoe.im/lucario/pkg/index"
	"go.zoe.im/lucario/pkg/metrics"
	"go.zoe.im/lucario/pkg/registry"
	"go.zoe.im/lucario/pkg/registry/source"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Set via -ldflags at build time.
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func main() {
	var (
		engines    = flag.String("engines", "", "comma-separated id=endpoint pairs (e.g. engine-0=tcp://host1:5560,engine-1=tcp://host2:5560)")
		listen     = flag.String("listen", ":50051", "gRPC listen address")
		httpListen = flag.String("http-listen", ":8080", "HTTP listen address")
		kubeconfig = flag.String("kubeconfig", "", "path to kubeconfig (omit for in-cluster)")
		namespace  = flag.String("namespace", "", "kubernetes namespace to watch (all if empty)")
		showVer    = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()

	if *showVer {
		fmt.Printf("lucario %s (commit=%s, built=%s)\n", version, commit, date)
		os.Exit(0)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	startTime := time.Now()

	// Log startup info.
	buildInfo, _ := debug.ReadBuildInfo()
	goVersion := ""
	if buildInfo != nil {
		goVersion = buildInfo.GoVersion
	}
	logger.Info("lucario starting",
		"version", version,
		"commit", commit,
		"built", date,
		"go", goVersion,
		"grpc", *listen,
		"http", *httpListen,
		"engines_flag", *engines,
		"namespace", *namespace,
	)

	// Set up context with signal handling.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Create metrics and start uptime tracker.
	m := metrics.New()
	m.StartUptimeTracker(ctx, startTime)

	// Create the shared index and wire metrics as observer.
	idx := index.New()
	idx.SetObserver(m)

	// Create the event handler that bridges consumer events to the index.
	handler := &indexHandler{idx: idx}

	// Track active consumers so registry callbacks can start/stop them.
	var mu sync.Mutex
	consumers := make(map[string]*consumer.Consumer)
	consumerCancels := make(map[string]context.CancelFunc)
	var wg sync.WaitGroup

	// Create the health checker.
	hc := healthcheck.New(nil, m, logger) // registry set below

	// Create the registry with lifecycle callbacks.
	reg := registry.NewRegistry(
		registry.WithLogger(logger),
		registry.WithOnAdd(func(e *engine.Engine) {
			mu.Lock()
			defer mu.Unlock()
			if _, exists := consumerCancels[e.ID]; exists {
				return
			}
			cctx, ccancel := context.WithCancel(ctx)
			consumerCancels[e.ID] = ccancel

			c := consumer.NewConsumer(e.ID, e.KVEventEndpoint, handler, logger)
			c.SetMetrics(m)
			consumers[e.ID] = c

			hc.RegisterConsumer(e.ID, c)
			m.OnEngineAdd(e.Model, string(e.Status))

			wg.Add(1)
			go func(id string) {
				defer wg.Done()
				if err := c.Run(cctx); err != nil {
					logger.Error("consumer error", "instance", id, "error", err)
				}
			}(e.ID)
		}),
		registry.WithOnRemove(func(e *engine.Engine) {
			mu.Lock()
			if cancel, ok := consumerCancels[e.ID]; ok {
				cancel()
				delete(consumerCancels, e.ID)
				delete(consumers, e.ID)
			}
			mu.Unlock()
			hc.UnregisterConsumer(e.ID)
			m.OnEngineRemove(e.Model, string(e.Status))
			idx.HandleAllBlocksCleared(e.ID)
		}),
	)

	// Wire health checker to registry now that it's created.
	hc = healthcheck.New(reg, m, logger)

	// Add sources based on flags.
	if *engines != "" {
		engineDefs, err := parseEngines(*engines)
		if err != nil {
			logger.Error("invalid --engines flag", "error", err)
			os.Exit(1)
		}
		var staticEngines []engine.Engine
		for _, spec := range engineDefs {
			staticEngines = append(staticEngines, engine.Engine{
				ID:              spec.ID,
				Model:           spec.Model,
				KVEventEndpoint: spec.Endpoint,
				Status:          engine.EngineStatusHealthy,
			})
		}
		reg.AddSource(ctx, source.NewStaticSource(staticEngines))
		logger.Info("static engines configured", "count", len(staticEngines))
	}

	// Add K8s source if kubeconfig is set or running in-cluster.
	if k8sClient := buildK8sClient(*kubeconfig, logger); k8sClient != nil {
		k8sSrc := source.NewK8sSource(k8sClient,
			source.WithK8sNamespace(*namespace),
			source.WithK8sLogger(logger),
		)
		reg.AddSource(ctx, k8sSrc)
	}

	// Start health checker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		hc.Run(ctx)
	}()

	// Start API servers.
	srv := api.NewServer(idx, reg, m, logger)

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
			shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutCancel()
			httpSrv.Shutdown(shutCtx)
		}()
		if err := httpSrv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
		}
	}()

	logger.Info("lucario started",
		"grpc", *listen,
		"http", *httpListen,
	)

	// Wait for shutdown signal.
	<-ctx.Done()
	logger.Info("shutting down...")

	// Cancel all consumer contexts for graceful drain.
	mu.Lock()
	for id, cancel := range consumerCancels {
		cancel()
		delete(consumerCancels, id)
	}
	mu.Unlock()

	// Wait up to 5s for goroutines to finish, then force exit.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Clean shutdown.
	case <-time.After(5 * time.Second):
		logger.Warn("graceful shutdown timed out, forcing exit")
	}

	// Collect total message counts.
	mu.Lock()
	var totalMsgs int64
	for _, c := range consumers {
		totalMsgs += c.MessageCount()
	}
	mu.Unlock()

	uptime := time.Since(startTime)
	logger.Info("lucario stopped",
		"uptime", uptime.String(),
		"total_messages", totalMsgs,
	)
}

type engineSpec struct {
	ID       string
	Endpoint string
	Model    string
}

func parseEngines(s string) ([]engineSpec, error) {
	var result []engineSpec
	if s == "" {
		return result, nil
	}

	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		// Format: [model/]id=endpoint
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("invalid engine spec %q: expected [model/]id=endpoint", pair)
		}
		spec := engineSpec{Endpoint: parts[1]}
		namePart := parts[0]
		if idx := strings.Index(namePart, "/"); idx >= 0 {
			spec.Model = namePart[:idx]
			spec.ID = namePart[idx+1:]
		} else {
			spec.ID = namePart
		}
		result = append(result, spec)
	}
	return result, nil
}

// buildK8sClient attempts to create a Kubernetes client.
// Returns nil if not configured and not in-cluster.
func buildK8sClient(kubeconfigPath string, logger *slog.Logger) kubernetes.Interface {
	var config *rest.Config
	var err error

	if kubeconfigPath != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
		if err != nil {
			logger.Error("failed to build kubeconfig", "path", kubeconfigPath, "error", err)
			return nil
		}
	} else {
		config, err = rest.InClusterConfig()
		if err != nil {
			// Not in cluster and no kubeconfig — skip K8s source.
			return nil
		}
	}

	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		logger.Error("failed to create kubernetes client", "error", err)
		return nil
	}
	logger.Info("kubernetes client configured")
	return client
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
