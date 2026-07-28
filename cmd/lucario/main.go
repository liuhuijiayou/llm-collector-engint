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
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/leader"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/metrics"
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
		os.Getenv("MY_POD_NAME"),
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

	kvService := kvcache.New(redisClient, instanceDiscovery)
	metricsService := metrics.New(redisClient, instanceDiscovery)
	grpcAPI.SetServices(kvService, metricsService)
	httpAPI.SetServices(kvService, metricsService)
	setLeaderDeadline := func(deadline time.Time) {
		leaderStateMu.Lock()
		defer leaderStateMu.Unlock()
		if stopping {
			return
		}
		leaderDeadline.Store(&deadline)
	}
	clearLeader := func() {
		leaderStateMu.Lock()
		leaderDeadline.Store(nil)
		leaderStateMu.Unlock()
	}
	kafkaConsumer, err = consumer.New(cfg.KafkaTopic, group, cfg.Bizdef, func() bool { return leaderActive(&leaderDeadline) }, kvService, metricsService)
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

	consumerErr := make(chan error, 1)
	go func() { consumerErr <- kafkaConsumer.Start() }()
	<-kafkaConsumer.Started()
	slog.Info("lucario Kafka consumer starting", "topic", cfg.KafkaTopic, "group", group)
	kessErr = make(chan error, 1)
	go func() { kessErr <- rpcServer.Start() }()
	slog.Info("lucario KESS gRPC server starting", "http_port", cfg.HTTPPort, "grpc_port", cfg.GRPCPort)

	electorErr = make(chan error, 1)
	kessDone, runErr := waitForServing(startupCtx, rpcServer.IsStopped, httpErr, consumerErr, kessErr)
	stopStartup()
	startupCanceled := errors.Is(runErr, context.Canceled) && ctx.Err() != nil
	if startupCanceled {
		runErr = nil
	}
	if runErr == nil && !startupCanceled {
		grpcAPI.SetActive(true)
		httpAPI.SetActive(true)
		httpAPI.SetReady(true)
		go func() {
			slog.Info("lucario waiting for leader lease", "leader_key", leader.RedisKey)
			electorErr <- elector.Run(ctx, setLeaderDeadline, clearLeader)
		}()
		electorStarted = true
		select {
		case <-ctx.Done():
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

func consumerGroup(service, paz, stage, pod string) (string, error) {
	if service == "" {
		return "", fmt.Errorf("KWS_SERVICE_NAME is required")
	}
	if paz == "" {
		return "", fmt.Errorf("KWS_SERVICE_PAZ is required")
	}
	if stage == "" {
		return "", fmt.Errorf("KWS_SERVICE_STAGE is required")
	}
	parts := strings.Split(pod, "-")
	suffix := parts[len(parts)-1]
	if suffix == "" {
		return "", fmt.Errorf("MY_POD_NAME must have a non-empty final segment")
	}
	return strings.ToLower(strings.Join([]string{service, paz, stage, suffix}, "-")), nil
}
