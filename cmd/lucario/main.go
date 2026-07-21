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
	httpAPI := apihttp.NewServer(redisClient)
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.HTTPPort))
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	httpServer := &http.Server{Handler: httpAPI.Handler()}
	httpErr := make(chan error, 1)
	go func() {
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
	}()
	defer func() {
		httpAPI.SetReady(false)
		shutdownCtx, shutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdown()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	if err := waitForRedis(ctx, redisClient); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("wait for Redis: %w", err)
	}
	elector, err := leader.New(redisClient, leader.RedisKey, cfg.Lease(), cfg.Renew())
	if err != nil {
		return fmt.Errorf("create leader elector: %w", err)
	}
	deactivate := func() {
		grpcAPI.SetActive(false)
		httpAPI.SetActive(false)
		httpAPI.SetReady(false)
	}
	electorErr := make(chan error, 1)
	go func() {
		httpAPI.SetReady(true)
		slog.Info("lucario waiting for leader lease", "leader_key", leader.RedisKey)
		electorErr <- elector.Run(ctx, func(leaderCtx context.Context) error {
			return runLeader(leaderCtx, cfg, redisClient, grpcAPI, httpAPI)
		}, deactivate)
	}()
	select {
	case <-ctx.Done():
		deactivate()
		if err := <-electorErr; err != nil {
			return fmt.Errorf("leader elector: %w", err)
		}
		return nil
	case err := <-httpErr:
		deactivate()
		cancel()
		if cleanupErr := <-electorErr; cleanupErr != nil {
			slog.Error("stop leader elector after HTTP server failure", "error", cleanupErr)
		}
		return fmt.Errorf("HTTP server: %w", err)
	case err := <-electorErr:
		deactivate()
		cancel()
		if err != nil {
			return fmt.Errorf("leader elector: %w", err)
		}
		return nil
	}
}

func runLeader(ctx context.Context, cfg config.Runtime, redisClient *redis.Client, grpcAPI *apigrpc.Server, httpAPI *apihttp.Server) error {
	instanceDiscovery, err := discovery.New(ctx, cfg.K8SMap, cfg.ExcludedDC, cfg.DiscoveryPortEnvKey())
	if err != nil {
		return fmt.Errorf("create Kubernetes discovery: %w", err)
	}
	defer instanceDiscovery.Close()

	kvService := kvcache.New(redisClient, instanceDiscovery)
	metricsService := metrics.New(redisClient, instanceDiscovery)
	grpcAPI.SetServices(kvService, metricsService)
	httpAPI.SetServices(kvService, metricsService)
	kafkaConsumer, err := consumer.New(cfg.KafkaTopic, cfg.KafkaGroup, cfg.Bizdef, cfg.KafkaCommitBatchSize, cfg.KafkaCommitInterval(), cfg.KafkaPartitionQueueCapacity, kvService, metricsService)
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
	errs := make(chan error, 2)
	go func() { errs <- kafkaConsumer.Start() }()
	go func() { errs <- rpcServer.Start() }()
	grpcAPI.SetActive(true)
	httpAPI.SetActive(true)
	slog.Info("lucario became leader", "http_port", cfg.HTTPPort, "grpc_port", cfg.GRPCPort, "topic", cfg.KafkaTopic)
	defer func() {
		grpcAPI.SetActive(false)
		httpAPI.SetActive(false)
		if err := kafkaConsumer.Close(); err != nil {
			slog.Error("close Kafka consumer", "error", err)
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rpcServer.StopWithContext(stopCtx)
		slog.Info("lucario stepped down")
	}()
	select {
	case <-ctx.Done():
		return nil
	case err := <-errs:
		return err
	}
}

func waitForRedis(ctx context.Context, client *redis.Client) error {
	for {
		if err := client.Commands().Ping().Err(); err == nil {
			return nil
		} else {
			slog.Error("ping Redis before leader election", "error", err)
		}
		if !wait(ctx, time.Second) {
			return ctx.Err()
		}
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func newLogger() (*slog.Logger, *lumberjack.Logger, error) {
	pod := os.Getenv("MY_POD_NAME")
	if pod == "" || filepath.Base(pod) != pod {
		return nil, nil, fmt.Errorf("MY_POD_NAME is required")
	}
	writer := &lumberjack.Logger{
		Filename:   filepath.Join("/home/web_server/kuaishou-runner/logs", pod, "lucario.log"),
		MaxSize:    100,
		MaxBackups: 10,
		LocalTime:  true,
	}
	return slog.New(slog.NewJSONHandler(writer, nil)), writer, nil
}
