package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	apigrpc "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/grpc"
	apihttp "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/api/http"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/config"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsnapshot"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/leader"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
	"git.corp.kuaishou.com/infra/infra-framework-go.git/kess"
	"gopkg.in/natefinch/lumberjack.v2"
)

const (
	bizDef              = "public"
	shutdownTimeout     = 10 * time.Second
	startupTimeout      = time.Minute
	startupPollInterval = 10 * time.Millisecond
)

func main() {
	command, commandArgs, commandErr := resolveCommand(os.Args[1:])
	if commandErr != nil {
		fmt.Fprintln(os.Stderr, commandErr)
		os.Exit(1)
	}

	var err error
	switch command {
	case "server":
		err = runServer()
	case "cleanup":
		err = runCleanup(commandArgs)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func resolveCommand(args []string) (string, []string, error) {
	if len(args) == 0 {
		return "server", nil, nil
	}
	switch args[0] {
	case "server", "cleanup":
		return args[0], args[1:], nil
	default:
		return "", nil, fmt.Errorf("unknown command: %s", args[0])
	}
}

func runServer() error {
	logger, logFile, logLevel, err := newLogger()
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer logFile.Close()
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	startupCtx, stopStartup := context.WithTimeout(ctx, startupTimeout)

	var (
		redisClient       *redis.Client
		grpcAPI           *apigrpc.Server
		httpAPI           *apihttp.Server
		httpServer        *http.Server
		instanceDiscovery *discovery.Discovery
		kafkaConsumer     *consumer.Consumer
		rpcServer         *kess.RPCServer
		kessErr           chan error
		electorErr        chan error
		kessDone          bool
		electorStarted    bool
		electorDone       bool
		leaderDeadline    atomic.Pointer[time.Time]
		snapshotRunner    *kvsnapshot.Runner
		leaderStateMu     sync.Mutex
		stopping          bool
	)
	defer func() {
		stopStartup()
		if httpAPI != nil {
			httpAPI.SetReady(false)
			httpAPI.SetActive(false)
		}
		leaderStateMu.Lock()
		stopping = true
		leaderDeadline.Store(nil)
		leaderStateMu.Unlock()
		if grpcAPI != nil {
			grpcAPI.SetActive(false)
		}
		cancel()

		shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
		defer stopShutdown()
		var wg sync.WaitGroup
		start := func(close func()) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				close()
			}()
		}
		if httpServer != nil {
			start(func() {
				if err := httpServer.Shutdown(shutdownCtx); err != nil {
					_ = httpServer.Close()
				}
			})
		}
		if kafkaConsumer != nil {
			start(func() {
				if err := kafkaConsumer.Close(shutdownCtx); err != nil {
					slog.Error("close Kafka consumer", "error", err)
				}
			})
		}
		if rpcServer != nil && kessErr != nil {
			start(func() {
				shutdownKESS(shutdownCtx, kessErr, kessDone, rpcServer.Unregister, rpcServer.GetGRPCServer().GracefulStop, rpcServer.GetGRPCServer().Stop)
			})
		}
		if instanceDiscovery != nil {
			start(instanceDiscovery.Close)
		}
		if electorStarted && !electorDone {
			start(func() {
				select {
				case err := <-electorErr:
					if err != nil {
						slog.Error("stop leader elector", "error", err)
					}
				case <-shutdownCtx.Done():
				}
			})
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			if snapshotRunner != nil {
				finalCtx, stopFinal := context.WithTimeout(shutdownCtx, 2*time.Second)
				if err := snapshotRunner.SaveNow(finalCtx); err != nil && !errors.Is(err, kvsnapshot.ErrSnapshotInProgress) {
					slog.Warn("final KV snapshot failed", "error", err)
				}
				stopFinal()
			}
			if redisClient != nil {
				if err := redisClient.Close(); err != nil {
					slog.Error("close Redis client", "error", err)
				}
			}
			close(done)
		}()
		select {
		case <-done:
		case <-shutdownCtx.Done():
			slog.Error("shutdown timed out", "error", shutdownCtx.Err())
		}
	}()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	logLevel.Set(cfg.SlogLevel())
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}

	redisClient, err = redis.New(cfg.RedisResource)
	if err != nil {
		return fmt.Errorf("create redis client: %w", err)
	}
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}

	grpcAPI = apigrpc.NewServer()
	httpAPI = apihttp.NewServer()
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.HTTPPort))
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	httpServer = newHTTPServer(httpAPI.Handler())
	httpErr := make(chan error, 1)
	go func() {
		httpErr <- httpServer.Serve(listener)
	}()

	serviceName := os.Getenv("KWS_SERVICE_NAME")
	group, err := consumerGroup(
		serviceName,
		os.Getenv("KWS_SERVICE_PAZ"),
		os.Getenv("KWS_SERVICE_STAGE"),
	)
	if err != nil {
		return err
	}
	elector, err := leader.New(redisClient, leader.RedisKey, cfg.Lease(), cfg.Renew())
	if err != nil {
		return fmt.Errorf("create leader elector: %w", err)
	}
	instanceDiscovery, err = discovery.New(ctx, startupCtx, cfg.K8SMap, cfg.ExcludedDC, cfg.DiscoveryPortEnvKey())
	if err != nil {
		return fmt.Errorf("create Kubernetes discovery: %w", err)
	}

	kvService := kvcache.New(instanceDiscovery)
	// Worker 级 LRU 淘汰挂在周期统计的同一 tick 上，直接复用统计快照：
	// 全局 hash 块数越过 max_hashes 高水位时按最近最久未访问顺序清空
	// Worker 的 hash 存储，直到回落到 x-a。
	lruMax, lruMargin := 0, 0
	if cfg.KVLRUEvictEnabled() {
		lruMax, lruMargin = cfg.KVLRUMax(), cfg.KVLRUMargin()
	}
	kvcache.StartStatsLogger(ctx, kvService.Cache(), 10*time.Second, lruMax, lruMargin)
	// WorkerPrefix TTL 兜底回收：丢失的 BlockRemoved 会让 PrefixHash 永久泄漏，
	// 后台 mark-sweep 按 UpdatedAt 回收孤立子树。不在事件热路径上。
	if cfg.KVTTLSweepEnabled() {
		kvcache.StartTTLSweeper(ctx, kvService.Cache(), cfg.KVPrefixTTL(), cfg.KVTTLSweepInterval())
	}
	metricsService := enginemetrics.New(ctx, redisClient, instanceDiscovery, cfg.MetricsRetention())
	grpcAPI.SetServices(kvService, metricsService)
	httpAPI.SetServices(kvService, metricsService)

	leaderAcquired := make(chan struct{})
	leaderLost := make(chan struct{}, 1)
	var leaderAcquiredOnce sync.Once
	setLeaderDeadline := func(deadline time.Time) {
		leaderStateMu.Lock()
		defer leaderStateMu.Unlock()
		if stopping {
			return
		}
		leaderDeadline.Store(&deadline)
		leaderAcquiredOnce.Do(func() { close(leaderAcquired) })
	}
	clearLeader := func() {
		leaderStateMu.Lock()
		leaderDeadline.Store(nil)
		leaderStateMu.Unlock()
		select {
		case leaderLost <- struct{}{}:
		default:
		}
	}
	kafkaConsumer, err = consumer.New(cfg.KafkaTopic, group, bizDef,
		func() bool { return leaderActive(&leaderDeadline) }, kvService, metricsService)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}
	rpcServer, err = kess.NewRPCServer(
		kess.WithServiceName(serviceName),
		kess.WithBizdef(bizDef),
		kess.WithPort(cfg.GRPCPort),
		kess.WithUnaryServerInterceptor(grpcAPI.UnaryInterceptor),
	)
	if err != nil {
		return fmt.Errorf("create KESS gRPC server: %w", err)
	}
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}
	grpcAPI.Register(rpcServer.GetGRPCServer())

	// 必须先获得有效 leader lease，才允许启动会推进 Kafka offset 的 Consumer。
	// 否则选主窗口中的消息可能修改即将被丢弃的本地内存，且旧 leader 与新 leader
	// 可能同时处理相同 Consumer Group 的消息。
	electorErr = make(chan error, 1)
	go func() {
		slog.Info("lucario waiting for leader lease", "leader_key", leader.RedisKey)
		electorErr <- elector.Run(ctx, setLeaderDeadline, clearLeader)
	}()
	electorStarted = true
	select {
	case <-leaderAcquired:
		slog.Info("lucario leader lease ready; continuing startup", "leader_key", leader.RedisKey)
	case err := <-electorErr:
		electorDone = true
		return stoppedError("leader elector startup", err)
	case err := <-httpErr:
		return stoppedError("HTTP server startup", err)
	case <-startupCtx.Done():
		return fmt.Errorf("wait for initial leader lease: %w", startupCtx.Err())
	}

	// 获得 lease 后、Kafka consumer 启动前加载最近一次完整 checkpoint。快照是
	// best-effort；缺失或 Redis 暂时不可用时允许从空 Cache 启动。
	snapshotRunner, err = setupKVSnapshot(startupCtx, cfg, redisClient, kvService)
	if err != nil {
		return fmt.Errorf("recover kv snapshot: %w", err)
	}
	if snapshotRunner != nil {
		go snapshotRunner.Run(ctx)
	}
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}
	if !leaderActive(&leaderDeadline) {
		return fmt.Errorf("leader lease lost during snapshot recovery")
	}

	consumerErr := make(chan error, 1)
	go func() { consumerErr <- kafkaConsumer.Start() }()
	<-kafkaConsumer.Started()
	slog.Info("lucario Kafka consumer starting", "topic", cfg.KafkaTopic, "group", group)
	kessErr = make(chan error, 1)
	go func() { kessErr <- rpcServer.Start() }()
	slog.Info("lucario KESS gRPC server starting", "http_port", cfg.HTTPPort, "grpc_port", cfg.GRPCPort)

	kessDone, runErr := waitForServing(startupCtx, rpcServer.IsStopped, httpErr, consumerErr, kessErr)
	stopStartup()
	startupCanceled := errors.Is(runErr, context.Canceled) && ctx.Err() != nil
	if startupCanceled {
		runErr = nil
	}
	if runErr == nil && !startupCanceled {
		if !leaderActive(&leaderDeadline) {
			runErr = fmt.Errorf("leader lease lost before service activation")
		}
	}
	if runErr == nil && !startupCanceled {
		grpcAPI.SetActive(true)
		httpAPI.SetActive(true)
		httpAPI.SetReady(true)
		select {
		case <-ctx.Done():
		case <-leaderLost:
			runErr = fmt.Errorf("leader lease lost while Kafka consumer was active")
		case err := <-httpErr:
			runErr = stoppedError("HTTP server", err)
		case err := <-consumerErr:
			runErr = stoppedError("Kafka consumer", err)
		case err := <-kessErr:
			kessDone = true
			runErr = stoppedError("KESS gRPC server", err)
		case err := <-electorErr:
			electorDone = true
			if ctx.Err() == nil {
				runErr = stoppedError("leader elector", err)
			}
		}
	}
	return runErr
}

// setupKVSnapshot loads the last complete generation and constructs the
// periodic writer. Redis failures are best-effort and never block Kafka startup.
func setupKVSnapshot(ctx context.Context, cfg config.Runtime, redisClient *redis.Client, kvService *kvcache.Service) (*kvsnapshot.Runner, error) {
	if !cfg.SinkEnabled() && !cfg.RecoveryLoadEnabled() {
		return nil, nil
	}
	commands := redisClient.Commands()
	store, err := kvsnapshot.New(commands, kvsnapshot.Config{
		Prefix: cfg.RedisSinkPrefix, GenerationTTL: cfg.RedisSnapshotGenerationTTL(),
	})
	if err != nil {
		return nil, err
	}
	if cfg.RecoveryLoadEnabled() {
		loadCtx, stopLoad := context.WithTimeout(ctx, cfg.RecoveryTimeout())
		store.RecoverApproximate(loadCtx, kvService.Cache())
		stopLoad()
	}
	if !cfg.SinkEnabled() {
		return nil, nil
	}
	runner, err := kvsnapshot.NewRunner(store, kvService.Cache(), cfg.RedisSnapshotInterval())
	if err != nil {
		return nil, err
	}
	slog.Info("periodic KV snapshot enabled", "prefix", cfg.RedisSinkPrefix,
		"interval", cfg.RedisSnapshotInterval(),
		"generation_ttl", cfg.RedisSnapshotGenerationTTL())
	return runner, nil
}

func waitForServing(ctx context.Context, kessStopped func() bool, httpDone, consumerDone, kessDone <-chan error) (bool, error) {
	ticker := time.NewTicker(startupPollInterval)
	defer ticker.Stop()
	for {
		select {
		case err := <-httpDone:
			return false, stoppedError("HTTP server startup", err)
		case err := <-consumerDone:
			return false, stoppedError("Kafka consumer startup", err)
		case err := <-kessDone:
			return true, stoppedError("KESS gRPC server startup", err)
		default:
		}
		if !kessStopped() {
			select {
			case err := <-httpDone:
				return false, stoppedError("HTTP server startup", err)
			case err := <-consumerDone:
				return false, stoppedError("Kafka consumer startup", err)
			case err := <-kessDone:
				return true, stoppedError("KESS gRPC server startup", err)
			default:
				return false, nil
			}
		}
		select {
		case err := <-httpDone:
			return false, stoppedError("HTTP server startup", err)
		case err := <-consumerDone:
			return false, stoppedError("Kafka consumer startup", err)
		case err := <-kessDone:
			return true, stoppedError("KESS gRPC server startup", err)
		case <-ctx.Done():
			return false, fmt.Errorf("wait for service startup: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func stoppedError(component string, err error) error {
	if err == nil || errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("%s stopped unexpectedly", component)
	}
	return fmt.Errorf("%s: %w", component, err)
}

func shutdownKESS(ctx context.Context, startDone <-chan error, startAlreadyDone bool, unregister func() error, gracefulStop, forceStop func()) {
	// The final unregister runs after Start returns so a late startup
	// registration cannot overwrite the first offline report.
	firstUnregister := make(chan error, 1)
	go func() { firstUnregister <- unregister() }()
	gracefulDone := make(chan struct{})
	go func() {
		gracefulStop()
		close(gracefulDone)
	}()
	select {
	case <-gracefulDone:
	case <-ctx.Done():
		forceStop()
		return
	}

	if !startAlreadyDone {
		select {
		case <-startDone:
		case <-ctx.Done():
			forceStop()
			slog.Error("wait for KESS gRPC server to stop", "error", ctx.Err())
			return
		}
	}
	select {
	case err := <-firstUnregister:
		if err != nil {
			slog.Error("unregister KESS gRPC server", "error", err)
		}
	case <-ctx.Done():
		slog.Error("wait for KESS unregister", "error", ctx.Err())
		return
	}

	finalUnregister := make(chan error, 1)
	go func() { finalUnregister <- unregister() }()
	select {
	case err := <-finalUnregister:
		if err != nil {
			slog.Error("final unregister KESS gRPC server", "error", err)
		}
	case <-ctx.Done():
		slog.Error("wait for final KESS unregister", "error", ctx.Err())
	}
}

func leaderActive(deadline *atomic.Pointer[time.Time]) bool {
	value := deadline.Load()
	return value != nil && time.Now().Before(*value)
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
	}
}

func newLogger() (*slog.Logger, *lumberjack.Logger, *slog.LevelVar, error) {
	filename, err := logFilename(os.Getenv("MY_POD_NAME"))
	if err != nil {
		return nil, nil, nil, err
	}
	writer := &lumberjack.Logger{
		Filename:   filename,
		MaxSize:    100,
		MaxBackups: 10,
		LocalTime:  true,
	}
	var level slog.LevelVar
	return slog.New(slog.NewJSONHandler(writer, &slog.HandlerOptions{Level: &level})), writer, &level, nil
}

func logFilename(pod string) (string, error) {
	if pod == "" || pod == "." || pod == ".." || strings.ContainsAny(pod, `/\`) {
		return "", fmt.Errorf("MY_POD_NAME must be a single file name")
	}
	return filepath.Join("/home/web_server/kuaishou-runner/logs", pod, "lucario.log"), nil
}

func consumerGroup(service, paz, stage string) (string, error) {
	if service == "" {
		return "", fmt.Errorf("KWS_SERVICE_NAME is required")
	}
	if paz == "" {
		return "", fmt.Errorf("KWS_SERVICE_PAZ is required")
	}
	if stage == "" {
		return "", fmt.Errorf("KWS_SERVICE_STAGE is required")
	}
	return strings.ToLower(strings.Join([]string{service, paz, stage, "kv-leader"}, "-")), nil
}
