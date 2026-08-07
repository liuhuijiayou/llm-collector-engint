// Package config loads Lucario's runtime configuration from Kconf.
package config

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"git.corp.kuaishou.com/infra/infra-framework-go.git/kconf"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

type Runtime struct {
	Bizdef          string `json:"bizdef"`
	KESSServiceName string `json:"kess_service_name"`
	KafkaTopic      string `json:"kafka_topic"`
	// KafkaPartitionCount is accepted for Kconf compatibility. Layer A no longer
	// needs a configured count after removal of the catch-up progress tracker.
	KafkaPartitionCount           int               `json:"kafka_partition_count"`
	RedisResource                 string            `json:"redis_resource"`
	EngineMetricsRetentionSeconds int               `json:"engine_metrics_retention_seconds"`
	LeaderLeaseSeconds            int               `json:"leader_lease_seconds"`
	LeaderRenewSeconds            int               `json:"leader_renew_seconds"`
	K8SMap                        map[string]string `json:"k8s_map"`
	ExcludedDC                    string            `json:"excluded_dc"`
	DiscoveryK8S                  *DiscoveryK8S     `json:"discovery_k8s"`

	// Layer E：周期性 Redis full snapshot。旧字段名为兼容现有 Kconf 保留。
	//
	// RedisSinkEnabled 用指针以区分「未配置」与「显式关闭」：未配置时默认开启。
	RedisSinkEnabled      *bool  `json:"redis_sink_enabled"`
	RedisSinkPrefix       string `json:"redis_sink_prefix"`
	RedisSinkShards       int    `json:"redis_sink_shards"`
	RedisSinkMaxRetry     int    `json:"redis_sink_max_retry"`
	RedisCursorTTLSeconds int    `json:"redis_cursor_ttl_seconds"`
	// RedisSnapshotIntervalSeconds controls best-effort full checkpoints. The
	// legacy sink fields remain accepted for configuration compatibility.
	RedisSnapshotIntervalSeconds int `json:"redis_snapshot_interval_seconds"`
	// RedisSnapshotGenerationTTLSeconds bounds leaked partial generations and
	// old payloads. It must be longer than the snapshot interval.
	RedisSnapshotGenerationTTLSeconds int `json:"redis_snapshot_generation_ttl_seconds"`

	// Layer F：Recovery。启动时从最近完整 generation 恢复内存账本。
	RecoveryEnabled         *bool `json:"recovery_enabled"`
	RecoveryScanBatchSize   int64 `json:"recovery_scan_batch_size"`
	RecoveryLoadConcurrency int   `json:"recovery_load_concurrency"`
	RecoveryPipelineDepth   int   `json:"recovery_pipeline_depth"`
	RecoveryTimeoutSeconds  int   `json:"recovery_timeout_seconds"`
	CatchUpFreshnessSeconds int   `json:"catchup_freshness_seconds"`
	CatchUpIdleSeconds      int   `json:"catchup_idle_seconds"`

	HTTPPort int `json:"-"`
	GRPCPort int `json:"-"`
}

type DiscoveryK8S struct {
	PortEnvKey string `json:"port_env_key"`
}

func (c Runtime) DiscoveryPortEnvKey() string {
	if c.DiscoveryK8S == nil || c.DiscoveryK8S.PortEnvKey == "" {
		return "AUTO_PORT3"
	}
	return c.DiscoveryK8S.PortEnvKey
}

func Load() (Runtime, error) {
	key := os.Getenv("KCONF_KEY")
	if key == "" {
		return Runtime{}, fmt.Errorf("KCONF_KEY is required")
	}
	raw, err := kconf.GetStringConfig(key)
	if err != nil {
		return Runtime{}, fmt.Errorf("read kconf %q: %w", key, err)
	}
	cfg, err := Parse(string(raw))
	if err != nil {
		return Runtime{}, err
	}
	if cfg.HTTPPort, err = envPort("AUTO_PORT0"); err != nil {
		return Runtime{}, err
	}
	if cfg.GRPCPort, err = envPort("AUTO_PORT1"); err != nil {
		return Runtime{}, err
	}
	return cfg, nil
}

func Parse(raw string) (Runtime, error) {
	decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(raw), 4096)
	var document any
	if err := decoder.Decode(&document); err != nil {
		return Runtime{}, fmt.Errorf("decode kconf YAML: %w", err)
	}
	if err := decoder.Decode(&document); err != io.EOF {
		if err != nil {
			return Runtime{}, fmt.Errorf("decode kconf YAML: %w", err)
		}
		return Runtime{}, fmt.Errorf("decode kconf YAML: multiple documents")
	}

	var cfg Runtime
	if err := yaml.UnmarshalStrict([]byte(raw), &cfg); err != nil {
		return Runtime{}, fmt.Errorf("decode kconf YAML: %w", err)
	}
	if cfg.KafkaTopic == "" || cfg.RedisResource == "" {
		return Runtime{}, fmt.Errorf("kconf YAML has required empty fields")
	}
	if cfg.EngineMetricsRetentionSeconds <= 0 {
		return Runtime{}, fmt.Errorf("engine_metrics_retention_seconds must be positive")
	}
	const maxDurationSeconds = int64(^uint64(0)>>1) / int64(time.Second)
	if int64(cfg.EngineMetricsRetentionSeconds) > maxDurationSeconds {
		return Runtime{}, fmt.Errorf("engine_metrics_retention_seconds is too large")
	}
	if cfg.LeaderLeaseSeconds <= 0 || cfg.LeaderRenewSeconds <= 0 || cfg.LeaderLeaseSeconds <= cfg.LeaderRenewSeconds {
		return Runtime{}, fmt.Errorf("leader_lease_seconds must be greater than leader_renew_seconds, both positive")
	}
	if err := cfg.validateLayerEF(); err != nil {
		return Runtime{}, err
	}
	return cfg, nil
}

// validateLayerEF 校验 Layer E/F 的配置。
//
// 只拒绝负值；零值一律视为「未配置」并在各层的 withDefaults 中填充默认，
// 沿用本项目既有的配置风格。
func (c Runtime) validateLayerEF() error {
	if c.RedisSinkShards < 0 || c.RedisSinkMaxRetry < 0 || c.RedisCursorTTLSeconds < 0 || c.RedisSnapshotIntervalSeconds < 0 || c.RedisSnapshotGenerationTTLSeconds < 0 {
		return fmt.Errorf("redis sink shards, max retry, cursor TTL, snapshot interval, and generation TTL must not be negative")
	}
	if c.RecoveryScanBatchSize < 0 || c.RecoveryLoadConcurrency < 0 || c.RecoveryPipelineDepth < 0 {
		return fmt.Errorf("recovery scan batch size, load concurrency, and pipeline depth must not be negative")
	}
	if c.RecoveryTimeoutSeconds < 0 || c.CatchUpFreshnessSeconds < 0 || c.CatchUpIdleSeconds < 0 {
		return fmt.Errorf("recovery timeout and catch-up windows must not be negative")
	}
	// Layer E 与 Layer F 读写同一份数据，前缀由同一个字段提供，因此无需交叉校验；
	// 但启用 Sink 而不启用 Recovery 会导致重启后从空账本开始并覆盖 Redis，
	// 属于危险组合，明确拒绝。
	if c.SinkEnabled() && !c.RecoveryLoadEnabled() {
		return fmt.Errorf("redis_sink_enabled requires recovery_enabled: writing without restoring would overwrite the snapshot")
	}
	if c.SinkEnabled() && c.RedisSnapshotGenerationTTL() <= c.RedisSnapshotInterval() {
		return fmt.Errorf("redis snapshot generation TTL must be longer than snapshot interval")
	}
	return nil
}

// SinkEnabled 表示是否启用周期性 full snapshot writer。旧名称为配置兼容保留。
func (c Runtime) SinkEnabled() bool {
	return c.RedisSinkEnabled == nil || *c.RedisSinkEnabled
}

// RecoveryLoadEnabled 表示是否启用 Layer F。未配置时默认开启。
func (c Runtime) RecoveryLoadEnabled() bool {
	return c.RecoveryEnabled == nil || *c.RecoveryEnabled
}

// RedisCursorTTL 是旧增量 Sink 的兼容配置；周期 full snapshot 不使用它。
func (c Runtime) RedisCursorTTL() time.Duration {
	if c.RedisCursorTTLSeconds <= 0 {
		return 72 * time.Hour
	}
	return time.Duration(c.RedisCursorTTLSeconds) * time.Second
}

func (c Runtime) RedisSnapshotInterval() time.Duration {
	if c.RedisSnapshotIntervalSeconds <= 0 {
		return 30 * time.Second
	}
	return time.Duration(c.RedisSnapshotIntervalSeconds) * time.Second
}

func (c Runtime) RedisSnapshotGenerationTTL() time.Duration {
	if c.RedisSnapshotGenerationTTLSeconds <= 0 {
		return 7 * 24 * time.Hour
	}
	return time.Duration(c.RedisSnapshotGenerationTTLSeconds) * time.Second
}

// RecoveryTimeout 返回近似恢复的启动预算，默认 5 秒。超时后从空 Cache
// 启动；较大的部署可显式调高，而不需要恢复水位或 catch-up gate。
func (c Runtime) RecoveryTimeout() time.Duration {
	if c.RecoveryTimeoutSeconds <= 0 {
		return 5 * time.Second
	}
	return time.Duration(c.RecoveryTimeoutSeconds) * time.Second
}

// CatchUpFreshness 返回「消息足够新即视为追平」的阈值，默认 5 秒。
func (c Runtime) CatchUpFreshness() time.Duration {
	if c.CatchUpFreshnessSeconds <= 0 {
		return 5 * time.Second
	}
	return time.Duration(c.CatchUpFreshnessSeconds) * time.Second
}

// CatchUpIdle 返回「无新消息即视为消费到底」的阈值，默认 3 秒。
func (c Runtime) CatchUpIdle() time.Duration {
	if c.CatchUpIdleSeconds <= 0 {
		return 3 * time.Second
	}
	return time.Duration(c.CatchUpIdleSeconds) * time.Second
}

func (c Runtime) Lease() time.Duration { return time.Duration(c.LeaderLeaseSeconds) * time.Second }
func (c Runtime) Renew() time.Duration { return time.Duration(c.LeaderRenewSeconds) * time.Second }
func (c Runtime) MetricsRetention() time.Duration {
	return time.Duration(c.EngineMetricsRetentionSeconds) * time.Second
}

func envPort(name string) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	port, err := strconv.Atoi(value)
	if err != nil || port < 1024 || port > 65535 {
		return 0, fmt.Errorf("%s must be a port between 1024 and 65535", name)
	}
	return port, nil
}
