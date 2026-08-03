package main

import (
	"context"
	"errors"
	"flag"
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
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvrecover"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsink"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/leader"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
	"git.corp.kuaishou.com/infra/infra-framework-go.git/kess"
	"gopkg.in/natefinch/lumberjack.v2"
)

var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

const (
	shutdownTimeout     = 10 * time.Second
	startupTimeout      = time.Minute
	startupPollInterval = 10 * time.Millisecond
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("lucario %s (commit=%s, built=%s)\n", version, commit, date)
		return nil
	}
	logger, logFile, err := newLogger()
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

	group, err := consumerGroup(
		os.Getenv("KWS_SERVICE_NAME"),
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
	kafkaConsumer, err = consumer.New(cfg.KafkaTopic, group, cfg.Bizdef, cfg.KafkaPartitionCount,
		func() bool { return leaderActive(&leaderDeadline) }, kvService, metricsService)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	if err := startupCtx.Err(); err != nil {
		return fmt.Errorf("service startup: %w", err)
	}
	rpcServer, err = kess.NewRPCServer(
		kess.WithServiceName(cfg.KESSServiceName),
		kess.WithBizdef(cfg.Bizdef),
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
	// 否则选主窗口中的消息只会修改内存并被 ACK，却因 follower 门控而不写 Redis，
	// 最终形成“Redis cursor 已推进、snapshot 中间有空洞”的不可恢复状态。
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

	// 获得 lease 后、Kafka consumer 启动前恢复内存账本与游标。等待选主的副本
	// 不预加载可能已经过期的 snapshot；真正成为 leader 的副本总是读取最新快照。
	recovery, err := setupRecovery(startupCtx, cfg, redisClient, kvService)
	if err != nil {
		return fmt.Errorf("recover kv snapshot: %w", err)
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
	// Layer F Phase 2→3：后台等待 Kafka 重放追平。HTTP/KESS 可以先完成
	// 监听和注册，但在 catch-up 成功前必须保持 inactive/not-ready，避免对外
	// 提供尚未追平的 snapshot。追平判定用消息时间水位而非 offset lag，
	// 因为 fwkafka 不暴露 HighWaterMarkOffset。
	catchUpDone := make(chan error, 1)
	stopCatchUp := func() {}
	if recovery != nil {
		var catchUpCtx context.Context
		catchUpCtx, stopCatchUp = context.WithTimeout(ctx, cfg.RecoveryTimeout())
		// waitForServing 或后续任一启动步骤都可能提前返回；无论走哪条路径，
		// 都要释放 WithTimeout 持有的 timer，并唤醒仍在等待的 catch-up goroutine。
		defer stopCatchUp()
		go func() {
			err := recovery.WaitForCatchUp(catchUpCtx, kafkaConsumer)
			if err != nil {
				err = fmt.Errorf("kv catch-up failed: phase=%s stats=%+v: %w",
					recovery.Phase(), recovery.Stats(), err)
			}
			catchUpDone <- err
		}()
	} else {
		catchUpDone <- nil
	}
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
		var catchUpKESSDone, catchUpElectorDone bool
		catchUpKESSDone, catchUpElectorDone, runErr = waitForRecoveryReady(
			ctx, catchUpDone, leaderLost, httpErr, consumerErr, kessErr, electorErr)
		kessDone = kessDone || catchUpKESSDone
		electorDone = electorDone || catchUpElectorDone
		stopCatchUp()
	}
	if runErr == nil && !startupCanceled {
		if recovery != nil && !recovery.Ready() {
			runErr = fmt.Errorf("kv catch-up completed without entering ready phase: phase=%s", recovery.Phase())
		} else if !leaderActive(&leaderDeadline) {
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

// waitForRecoveryReady 在 API 保持 inactive/not-ready 时等待 Kafka catch-up。
// 等待期间任一核心组件退出或 leader lease 丢失都必须终止启动。
// 两个 bool 表示对应的 done channel 已被消费，供关闭流程避免重复等待。
func waitForRecoveryReady(
	ctx context.Context,
	catchUpDone <-chan error,
	leaderLost <-chan struct{},
	httpDone, consumerDone, kessDone, electorDone <-chan error,
) (bool, bool, error) {
	select {
	case err := <-catchUpDone:
		if err != nil {
			return false, false, err
		}
		return false, false, nil
	case <-leaderLost:
		return false, false, fmt.Errorf("leader lease lost during kv catch-up")
	case err := <-httpDone:
		return false, false, stoppedError("HTTP server during kv catch-up", err)
	case err := <-consumerDone:
		return false, false, stoppedError("Kafka consumer during kv catch-up", err)
	case err := <-kessDone:
		return true, false, stoppedError("KESS gRPC server during kv catch-up", err)
	case err := <-electorDone:
		return false, true, stoppedError("leader elector during kv catch-up", err)
	case <-ctx.Done():
		return false, false, fmt.Errorf("wait for kv catch-up: %w", ctx.Err())
	}
}

// setupRecovery 装配 Layer E（Redis Sink）与 Layer F（Recovery）。
//
// 返回的 Coordinator 已完成 Phase 1（snapshot 已回填内存），调用方随后启动
// Kafka consumer 并等待 Phase 2→3 成功后再对外激活服务。两层均关闭时返回 nil。
func setupRecovery(ctx context.Context, cfg config.Runtime, redisClient *redis.Client, kvService *kvcache.Service) (*kvrecover.Coordinator, error) {
	if !cfg.SinkEnabled() && !cfg.RecoveryLoadEnabled() {
		return nil, nil
	}
	commands := redisClient.Commands()

	// Layer F 先行：必须在任何写入之前完成，否则会与自己的 snapshot 竞争。
	var coordinator *kvrecover.Coordinator
	if cfg.RecoveryLoadEnabled() {
		loader, err := kvrecover.NewLoader(commands, kvrecover.Config{
			Prefix:          cfg.RedisSinkPrefix,
			ScanBatchSize:   cfg.RecoveryScanBatchSize,
			LoadConcurrency: cfg.RecoveryLoadConcurrency,
			PipelineDepth:   cfg.RecoveryPipelineDepth,
		})
		if err != nil {
			return nil, err
		}
		coordinator, err = kvrecover.NewCoordinator(loader, kvService.Cache(), kvService.Cursors(),
			kvrecover.CatchUpConfig{
				Freshness:   cfg.CatchUpFreshness(),
				IdleTimeout: cfg.CatchUpIdle(),
			}, nil)
		if err != nil {
			return nil, err
		}
		loadCtx, stopLoad := context.WithTimeout(ctx, cfg.RecoveryTimeout())
		defer stopLoad()
		if err := coordinator.LoadSnapshot(loadCtx); err != nil {
			return nil, err
		}
	}

	// Layer E 后置：只有恢复完成后才允许写入，避免把空账本刷回 Redis。
	if cfg.SinkEnabled() {
		sink, err := kvsink.New(commands, kvsink.Config{
			Prefix:    cfg.RedisSinkPrefix,
			Shards:    cfg.RedisSinkShards,
			MaxRetry:  cfg.RedisSinkMaxRetry,
			CursorTTL: cfg.RedisCursorTTL(),
		}, nil)
		if err != nil {
			return nil, err
		}
		kvService.SetSink(sink)
		slog.Info("lucario redis sink enabled", "prefix", cfg.RedisSinkPrefix)
	}
	return coordinator, nil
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

func newLogger() (*slog.Logger, *lumberjack.Logger, error) {
	filename, err := logFilename(os.Getenv("MY_POD_NAME"))
	if err != nil {
		return nil, nil, err
	}
	writer := &lumberjack.Logger{
		Filename:   filename,
		MaxSize:    100,
		MaxBackups: 10,
		LocalTime:  true,
	}
	return slog.New(slog.NewJSONHandler(writer, nil)), writer, nil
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
