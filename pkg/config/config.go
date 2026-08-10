// Package config loads Lucario's runtime configuration from Kconf.
package config

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"git.corp.kuaishou.com/infra/infra-framework-go.git/kconf"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

type Runtime struct {
	KafkaTopic                    string            `json:"kafka_topic"`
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
	RedisCursorTTLSeconds int    `json:"redis_cursor_ttl_seconds"`
	// RedisSnapshotIntervalSeconds controls best-effort full checkpoints. The
	// legacy sink fields remain accepted for configuration compatibility.
	RedisSnapshotIntervalSeconds int `json:"redis_snapshot_interval_seconds"`
	// RedisSnapshotGenerationTTLSeconds bounds leaked partial generations and
	// old payloads. It must be longer than the snapshot interval.
	RedisSnapshotGenerationTTLSeconds int `json:"redis_snapshot_generation_ttl_seconds"`

	// Layer F：Recovery。启动时从最近完整 generation 恢复内存账本。
	RecoveryEnabled        *bool `json:"recovery_enabled"`
	RecoveryTimeoutSeconds int   `json:"recovery_timeout_seconds"`

	// Layer D：WorkerPrefix TTL 兜底回收。丢失的 BlockRemoved 会让 PrefixHash
	// 永久泄漏在内存里，后台 mark-sweep 按 UpdatedAt 回收孤立子树。
	//
	// KVPrefixTTLEnabled 用指针以区分「未配置」与「显式关闭」：未配置时默认开启。
	KVPrefixTTLEnabled        *bool `json:"kv_prefix_ttl_enabled"`
	KVPrefixTTLSeconds        int   `json:"kv_prefix_ttl_seconds"`
	KVTTLSweepIntervalSeconds int   `json:"kv_ttl_sweep_interval_seconds"`

	// Layer D：Worker 级 LRU 淘汰。全局 hash 块数超过高水位
	// kv_lru_max_hashes (x，默认一亿) 时，按最近最久未访问的 Worker 顺序
	// 整体清空其 hash 存储，直到块数回落到 x - kv_lru_evict_margin
	// (a，默认 5 万) 以下。
	//
	// KVLRUEnabled 用指针以区分「未配置」与「显式关闭」：未配置时默认开启。
	KVLRUEnabled     *bool `json:"kv_lru_evict_enabled"`
	KVLRUMaxHashes   int   `json:"kv_lru_max_hashes"`
	KVLRUEvictMargin int   `json:"kv_lru_evict_margin"`

	// Perf 指标上报的 namespace。未配置（nil）走生产 namespace
	// public.cloud.lucario；显式置 true 切到 public.cloud.lucario.test，
	// 用于把压测/灰度产生的脏数据隔离到独立的 grafana 数据源。
	PerfNamespaceTest *bool `json:"perf_namespace_test"`

	LogLevel string `json:"log_level"`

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
	if c.RedisCursorTTLSeconds < 0 || c.RedisSnapshotIntervalSeconds < 0 || c.RedisSnapshotGenerationTTLSeconds < 0 {
		return fmt.Errorf("redis sink cursor TTL, snapshot interval, and generation TTL must not be negative")
	}
	if c.RecoveryTimeoutSeconds < 0 {
		return fmt.Errorf("recovery timeout must not be negative")
	}
	if c.KVPrefixTTLSeconds < 0 || c.KVTTLSweepIntervalSeconds < 0 {
		return fmt.Errorf("kv prefix TTL and sweep interval must not be negative")
	}
	if c.KVLRUMaxHashes < 0 || c.KVLRUEvictMargin < 0 {
		return fmt.Errorf("kv LRU max hashes and evict margin must not be negative")
	}
	// 滞回带必须严格小于高水位，否则淘汰目标 x-a 非正，一轮淘汰会清空全部
	// Worker 的 hash 存储。用生效值校验：只调低高水位而不改滞回带时，
	// 默认的 5 万滞回带可能反超新的高水位。
	if c.KVLRUEvictEnabled() && c.KVLRUMargin() >= c.KVLRUMax() {
		return fmt.Errorf("kv_lru_evict_margin must be smaller than kv_lru_max_hashes")
	}
	// TTL 是泄漏兜底，不是一致性机制：扫描周期必须明显短于 TTL，否则单个
	// 泄漏条目的实际存活时间会被扫描间隔而不是 TTL 决定。
	if c.KVTTLSweepEnabled() && c.KVTTLSweepInterval() >= c.KVPrefixTTL() {
		return fmt.Errorf("kv_ttl_sweep_interval_seconds must be shorter than kv_prefix_ttl_seconds")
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

// KVTTLSweepEnabled 表示是否启用 WorkerPrefix TTL 兜底回收。未配置时默认开启。
func (c Runtime) KVTTLSweepEnabled() bool {
	return c.KVPrefixTTLEnabled == nil || *c.KVPrefixTTLEnabled
}

// KVPrefixTTL 是单个 WorkerPrefix 在没有任何刷新时的最长存活时间，默认 24 小时。
//
// 它只用于回收「BlockRemoved 丢失」留下的孤立 PrefixHash，因此可以设得很长：
// 仍被访问的热前缀由 mark-sweep 的祖先保护规则留存，不依赖 TTL 刷新。
func (c Runtime) KVPrefixTTL() time.Duration {
	if c.KVPrefixTTLSeconds <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(c.KVPrefixTTLSeconds) * time.Second
}

// KVTTLSweepInterval 是后台 mark-sweep 的触发周期，默认 1 小时。
func (c Runtime) KVTTLSweepInterval() time.Duration {
	if c.KVTTLSweepIntervalSeconds <= 0 {
		return time.Hour
	}
	return time.Duration(c.KVTTLSweepIntervalSeconds) * time.Second
}

// KVLRUEvictEnabled 表示是否启用 Worker 级 LRU 淘汰。未配置时默认开启：
// 关闭它会静默失去全局 hash 块数的内存兜底。
func (c Runtime) KVLRUEvictEnabled() bool {
	return c.KVLRUEnabled == nil || *c.KVLRUEnabled
}

// KVLRUMax 是全局 hash 块数的高水位 x，默认一亿。
func (c Runtime) KVLRUMax() int {
	if c.KVLRUMaxHashes <= 0 {
		return 100_000_000
	}
	return c.KVLRUMaxHashes
}

// KVLRUMargin 是滞回带 a，默认 5 万。
func (c Runtime) KVLRUMargin() int {
	if c.KVLRUEvictMargin <= 0 {
		return 50_000
	}
	return c.KVLRUEvictMargin
}

// KVLRUEvictTarget 返回淘汰停止线 x-a：LRU 淘汰会清理到全局块数不高于该值。
func (c Runtime) KVLRUEvictTarget() int {
	return c.KVLRUMax() - c.KVLRUMargin()
}

// PerfUseTestNamespace 表示 perf 指标是否上报到测试 namespace
// (public.cloud.lucario.test)。未配置时默认走生产 namespace。
func (c Runtime) PerfUseTestNamespace() bool {
	return c.PerfNamespaceTest != nil && *c.PerfNamespaceTest
}

func (c Runtime) Lease() time.Duration { return time.Duration(c.LeaderLeaseSeconds) * time.Second }
func (c Runtime) Renew() time.Duration { return time.Duration(c.LeaderRenewSeconds) * time.Second }

func (c Runtime) SlogLevel() slog.Level {
	var level slog.Level
	if err := level.UnmarshalText([]byte(c.LogLevel)); err != nil {
		return slog.LevelInfo
	}
	return level
}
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
