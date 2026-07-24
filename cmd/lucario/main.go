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

const shutdownTimeout = 10 * time.Second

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
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	redisClient, err := redis.New(cfg.RedisResource)
	if err != nil {
		return fmt.Errorf("create redis client: %w", err)
	}
	defer redisClient.Close()

	grpcAPI := apigrpc.NewServer()
	httpAPI := apihttp.NewServer()
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.HTTPPort))
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	httpServer := newHTTPServer(httpAPI.Handler())
	httpErr := make(chan error, 1)
	go func() {
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
	}()
	defer func() {
		httpAPI.SetReady(false)
		shutdownCtx, shutdown := context.WithTimeout(context.Background(), shutdownTimeout)
		defer shutdown()
		_ = httpServer.Shutdown(shutdownCtx)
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
	instanceDiscovery, err := discovery.New(ctx, cfg.K8SMap, cfg.ExcludedDC, cfg.DiscoveryPortEnvKey())
	if err != nil {
		return fmt.Errorf("create Kubernetes discovery: %w", err)
	}
	defer instanceDiscovery.Close()

	kvService := kvcache.New(redisClient, instanceDiscovery)
	metricsService := metrics.New(redisClient, instanceDiscovery)
	grpcAPI.SetServices(kvService, metricsService)
	httpAPI.SetServices(kvService, metricsService)
	var leaderDeadline atomic.Pointer[time.Time]
	var leaderStateMu sync.Mutex
	stopping := false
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
	kafkaConsumer, err := consumer.New(cfg.KafkaTopic, group, cfg.Bizdef, cfg.KafkaCommitBatchSize, cfg.KafkaCommitInterval(), cfg.KafkaPartitionQueueCapacity, func() bool { return leaderActive(&leaderDeadline) }, kvService, metricsService)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	rpcServer, err := kess.NewRPCServer(
		kess.WithServiceName(cfg.KESSServiceName),
		kess.WithBizdef(cfg.Bizdef),
		kess.WithPort(cfg.GRPCPort),
		kess.WithUnaryServerInterceptor(grpcAPI.UnaryInterceptor),
	)
	if err != nil {
		return fmt.Errorf("create KESS gRPC server: %w", err)
	}
	grpcAPI.Register(rpcServer.GetGRPCServer())

	consumerErr := make(chan error, 1)
	go func() { consumerErr <- kafkaConsumer.Start() }()
	slog.Info("lucario Kafka consumer starting", "topic", cfg.KafkaTopic, "group", group)
	kessErr := make(chan error, 1)
	go func() { kessErr <- rpcServer.Start() }()
	grpcAPI.SetActive(true)
	httpAPI.SetActive(true)
	httpAPI.SetReady(true)
	slog.Info("lucario KESS gRPC server starting", "http_port", cfg.HTTPPort, "grpc_port", cfg.GRPCPort)

	electorErr := make(chan error, 1)
	go func() {
		slog.Info("lucario waiting for leader lease", "leader_key", leader.RedisKey)
		electorErr <- elector.Run(ctx, setLeaderDeadline, clearLeader)
	}()
	var runErr error
	electorDone := false
	kessDone := false
	select {
	case <-ctx.Done():
	case err := <-httpErr:
		runErr = fmt.Errorf("HTTP server: %w", err)
	case err := <-consumerErr:
		runErr = fmt.Errorf("Kafka consumer: %w", err)
	case err := <-kessErr:
		kessDone = true
		if err == nil {
			runErr = fmt.Errorf("KESS gRPC server stopped unexpectedly")
		} else {
			runErr = fmt.Errorf("KESS gRPC server: %w", err)
		}
	case err := <-electorErr:
		electorDone = true
		if err != nil {
			runErr = fmt.Errorf("leader elector: %w", err)
		}
	}
	httpAPI.SetReady(false)
	leaderStateMu.Lock()
	stopping = true
	leaderDeadline.Store(nil)
	leaderStateMu.Unlock()
	grpcAPI.SetActive(false)
	httpAPI.SetActive(false)
	cancel()
	consumerCloseErr := make(chan error, 1)
	go func() { consumerCloseErr <- kafkaConsumer.Close() }()
	kessShutdownCtx, cancelKESSShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	shutdownKESS(kessShutdownCtx, kessErr, kessDone, rpcServer.Unregister, rpcServer.GetGRPCServer().Stop)
	cancelKESSShutdown()
	if err := <-consumerCloseErr; err != nil {
		slog.Error("close Kafka consumer", "error", err)
	}
	if !electorDone {
		if err := <-electorErr; err != nil {
			if runErr == nil {
				runErr = fmt.Errorf("leader elector: %w", err)
			} else {
				slog.Error("stop leader elector", "error", err)
			}
		}
	}
	return runErr
}

func shutdownKESS(ctx context.Context, startDone <-chan error, startAlreadyDone bool, unregister func() error, stop func()) {
	// The final unregister runs after Start returns so a late startup
	// registration cannot overwrite the first offline report.
	firstUnregister := make(chan error, 1)
	go func() { firstUnregister <- unregister() }()
	stop()

	if !startAlreadyDone {
		select {
		case <-startDone:
		case <-ctx.Done():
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
