package config

import (
	"testing"
	"time"
)

// Layer E/F 的配置校验。本文件刻意只测 Parse 的纯逻辑，不触发 kconf。
//
// 注意 pkg/config 的测试整体依赖 kess-agent（kconf 的 init 会 Fatalf），
// 因此这些用例在本地可能无法执行；它们的价值在 CI 环境。

func layerEFConfig(extra string) string {
	base := `{"kafka_topic":"t","redis_resource":"r",` +
		`"engine_metrics_retention_seconds":600,"leader_lease_seconds":10,"leader_renew_seconds":3`
	if extra != "" {
		base += "," + extra
	}
	return base + "}"
}

// ttlConfig 只包含 Runtime 当前实际存在的字段。
//
// 不复用 layerEFConfig：它的 base 仍带已从 Runtime 移除的 kafka_partition_count，
// 而 Parse 使用 UnmarshalStrict，因此依赖它的用例在当前代码下已经失败（与本次
// TTL 变更无关）。
func ttlConfig(extra string) string {
	base := `{"kafka_topic":"t","redis_resource":"r",` +
		`"engine_metrics_retention_seconds":600,"leader_lease_seconds":10,"leader_renew_seconds":3`
	if extra != "" {
		base += "," + extra
	}
	return base + "}"
}

func TestParseDefaultsEnableBothLayers(t *testing.T) {
	cfg, err := Parse(layerEFConfig(""))
	if err != nil {
		t.Fatal(err)
	}
	// 未配置时两层都应默认开启，否则升级后会静默失去持久化能力。
	if !cfg.SinkEnabled() {
		t.Error("sink must default to enabled")
	}
	if !cfg.RecoveryLoadEnabled() {
		t.Error("recovery must default to enabled")
	}
}

func TestParseRejectsSinkWithoutRecovery(t *testing.T) {
	// 只写不恢复：重启后从空账本开始，并把空状态刷回 Redis，
	// 等于主动销毁唯一的恢复数据源。
	_, err := Parse(layerEFConfig(`"recovery_enabled":false`))
	if err == nil {
		t.Fatal("expected rejection of sink-without-recovery")
	}
}

func TestParseAllowsBothDisabled(t *testing.T) {
	cfg, err := Parse(layerEFConfig(`"redis_sink_enabled":false,"recovery_enabled":false`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SinkEnabled() || cfg.RecoveryLoadEnabled() {
		t.Fatal("both layers should be disabled")
	}
}

func TestParseAllowsRecoveryWithoutSink(t *testing.T) {
	// 只读不写是安全的（例如只想验证恢复流程）。
	if _, err := Parse(layerEFConfig(`"redis_sink_enabled":false`)); err != nil {
		t.Fatal(err)
	}
}

func TestParseRejectsNegativeLayerEFValues(t *testing.T) {
	// 只保留 Runtime 当前仍存在的字段；指向已删除字段的用例会被 UnmarshalStrict
	// 提前拒绝，无法真正验证「负值被拒绝」。
	for _, extra := range []string{
		`"redis_cursor_ttl_seconds":-1`,
		`"redis_snapshot_interval_seconds":-1`,
		`"redis_snapshot_generation_ttl_seconds":-1`,
		`"recovery_timeout_seconds":-1`,
		`"kv_prefix_ttl_seconds":-1`,
		`"kv_ttl_sweep_interval_seconds":-1`,
	} {
		if _, err := Parse(layerEFConfig(extra)); err == nil {
			t.Errorf("expected rejection for %s", extra)
		}
	}
}

func TestLayerEFDurationDefaults(t *testing.T) {
	cfg, err := Parse(layerEFConfig(""))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.RecoveryTimeout(); got != 5*time.Second {
		t.Errorf("RecoveryTimeout=%v, want 5s", got)
	}
	if got := cfg.RedisCursorTTL(); got != 72*time.Hour {
		t.Errorf("RedisCursorTTL=%v, want 72h", got)
	}
	if got := cfg.RedisSnapshotInterval(); got != 30*time.Second {
		t.Errorf("RedisSnapshotInterval=%v, want 30s", got)
	}
	if got := cfg.RedisSnapshotGenerationTTL(); got != 7*24*time.Hour {
		t.Errorf("RedisSnapshotGenerationTTL=%v, want 7d", got)
	}
}

func TestLayerEFDurationOverrides(t *testing.T) {
	cfg, err := Parse(layerEFConfig(`"recovery_timeout_seconds":60,"redis_cursor_ttl_seconds":3600,"redis_snapshot_interval_seconds":45,"redis_snapshot_generation_ttl_seconds":3600`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.RecoveryTimeout().Seconds(); got != 60 {
		t.Errorf("RecoveryTimeout=%v, want 60s", got)
	}
	if got := cfg.RedisCursorTTL(); got != time.Hour {
		t.Errorf("RedisCursorTTL=%v, want 1h", got)
	}
	if got := cfg.RedisSnapshotInterval(); got != 45*time.Second {
		t.Errorf("RedisSnapshotInterval=%v, want 45s", got)
	}
	if got := cfg.RedisSnapshotGenerationTTL(); got != time.Hour {
		t.Errorf("RedisSnapshotGenerationTTL=%v, want 1h", got)
	}
}

func TestKVPrefixTTLDefaults(t *testing.T) {
	cfg, err := Parse(ttlConfig(""))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.KVPrefixTTL(); got != 24*time.Hour {
		t.Errorf("KVPrefixTTL=%v, want 24h", got)
	}
	if got := cfg.KVTTLSweepInterval(); got != time.Hour {
		t.Errorf("KVTTLSweepInterval=%v, want 1h", got)
	}
	// TTL 兜底回收未配置时必须默认开启，否则升级后会静默失去唯一的泄漏防线。
	if !cfg.KVTTLSweepEnabled() {
		t.Error("kv prefix TTL sweep must default to enabled")
	}
}

func TestKVPrefixTTLOverrides(t *testing.T) {
	cfg, err := Parse(ttlConfig(`"kv_prefix_ttl_seconds":7200,"kv_ttl_sweep_interval_seconds":600`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.KVPrefixTTL(); got != 2*time.Hour {
		t.Errorf("KVPrefixTTL=%v, want 2h", got)
	}
	if got := cfg.KVTTLSweepInterval(); got != 10*time.Minute {
		t.Errorf("KVTTLSweepInterval=%v, want 10m", got)
	}
}

func TestKVPrefixTTLCanBeDisabled(t *testing.T) {
	cfg, err := Parse(ttlConfig(`"kv_prefix_ttl_enabled":false`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KVTTLSweepEnabled() {
		t.Fatal("kv prefix TTL sweep should be disabled")
	}
}

func TestKVPrefixTTLRejectsNegativeValues(t *testing.T) {
	for _, extra := range []string{
		`"kv_prefix_ttl_seconds":-1`,
		`"kv_ttl_sweep_interval_seconds":-1`,
	} {
		if _, err := Parse(ttlConfig(extra)); err == nil {
			t.Errorf("expected rejection for %s", extra)
		}
	}
}

// 扫描周期不短于 TTL 时，条目实际存活时间由扫描间隔而非 TTL 决定，属于配置错误。
func TestParseRejectsSweepIntervalNotShorterThanTTL(t *testing.T) {
	for _, extra := range []string{
		`"kv_prefix_ttl_seconds":3600,"kv_ttl_sweep_interval_seconds":3600`,
		`"kv_prefix_ttl_seconds":3600,"kv_ttl_sweep_interval_seconds":7200`,
	} {
		if _, err := Parse(ttlConfig(extra)); err == nil {
			t.Errorf("expected rejection for %s", extra)
		}
	}
}

// 关闭 TTL 后不再校验周期与 TTL 的关系，避免遗留配置阻塞启动。
func TestParseSkipsSweepIntervalCheckWhenDisabled(t *testing.T) {
	if _, err := Parse(ttlConfig(`"kv_prefix_ttl_enabled":false,"kv_prefix_ttl_seconds":3600,"kv_ttl_sweep_interval_seconds":7200`)); err != nil {
		t.Fatal(err)
	}
}

func TestParseRejectsSnapshotTTLNotLongerThanInterval(t *testing.T) {
	if _, err := Parse(layerEFConfig(`"redis_snapshot_interval_seconds":60,"redis_snapshot_generation_ttl_seconds":60`)); err == nil {
		t.Fatal("snapshot generation TTL equal to interval was accepted")
	}
}

func TestKVLRUEvictionDefaults(t *testing.T) {
	cfg, err := Parse(ttlConfig(""))
	if err != nil {
		t.Fatal(err)
	}
	// LRU 淘汰未配置时必须默认开启，且默认水位 x=1 亿、滞回带 a=5 万，
	// 否则升级后会静默失去全局 hash 块数的内存兜底。
	if !cfg.KVLRUEvictEnabled() {
		t.Error("kv LRU eviction must default to enabled")
	}
	if got := cfg.KVLRUMax(); got != 100_000_000 {
		t.Errorf("KVLRUMax=%d, want 100000000", got)
	}
	if got := cfg.KVLRUMargin(); got != 50_000 {
		t.Errorf("KVLRUMargin=%d, want 50000", got)
	}
	if got := cfg.KVLRUEvictTarget(); got != 100_000_000-50_000 {
		t.Errorf("KVLRUEvictTarget=%d, want %d", got, 100_000_000-50_000)
	}
}

func TestKVLRUEvictionOverrides(t *testing.T) {
	cfg, err := Parse(ttlConfig(`"kv_lru_max_hashes":200000,"kv_lru_evict_margin":30000`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.KVLRUMax(); got != 200_000 {
		t.Errorf("KVLRUMax=%d, want 200000", got)
	}
	if got := cfg.KVLRUMargin(); got != 30_000 {
		t.Errorf("KVLRUMargin=%d, want 30000", got)
	}
	if got := cfg.KVLRUEvictTarget(); got != 170_000 {
		t.Errorf("KVLRUEvictTarget=%d, want 170000", got)
	}
}

func TestKVLRUEvictionCanBeDisabled(t *testing.T) {
	cfg, err := Parse(ttlConfig(`"kv_lru_evict_enabled":false`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KVLRUEvictEnabled() {
		t.Fatal("kv LRU eviction should be disabled")
	}
}

func TestKVLRUEvictionRejectsNegativeValues(t *testing.T) {
	for _, extra := range []string{
		`"kv_lru_max_hashes":-1`,
		`"kv_lru_evict_margin":-1`,
	} {
		if _, err := Parse(ttlConfig(extra)); err == nil {
			t.Errorf("expected rejection for %s", extra)
		}
	}
}

// 滞回带不小于高水位时淘汰目标 x-a 非正，一轮淘汰会清空全部 Worker，
// 属于配置错误。用生效值校验：只调低高水位时默认的 5 万滞回带也会反超。
func TestKVLRUEvictionRejectsMarginNotSmallerThanMax(t *testing.T) {
	for _, extra := range []string{
		`"kv_lru_max_hashes":1000,"kv_lru_evict_margin":1000`,
		`"kv_lru_max_hashes":1000,"kv_lru_evict_margin":2000`,
		`"kv_lru_max_hashes":1000`, // 默认滞回带 50000 >= 1000
	} {
		if _, err := Parse(ttlConfig(extra)); err == nil {
			t.Errorf("expected rejection for %s", extra)
		}
	}
}

// 关闭淘汰后不再校验水位与滞回带的关系，避免遗留配置阻塞启动。
func TestKVLRUEvictionSkipsMarginCheckWhenDisabled(t *testing.T) {
	if _, err := Parse(ttlConfig(`"kv_lru_evict_enabled":false,"kv_lru_max_hashes":1000`)); err != nil {
		t.Fatal(err)
	}
}
