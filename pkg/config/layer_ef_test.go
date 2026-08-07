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
	base := `{"kafka_topic":"t","kafka_partition_count":4,"redis_resource":"r",` +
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
	for _, extra := range []string{
		`"redis_sink_shards":-1`,
		`"redis_sink_max_retry":-1`,
		`"redis_cursor_ttl_seconds":-1`,
		`"redis_snapshot_interval_seconds":-1`,
		`"redis_snapshot_generation_ttl_seconds":-1`,
		`"recovery_scan_batch_size":-1`,
		`"recovery_load_concurrency":-1`,
		`"recovery_pipeline_depth":-1`,
		`"recovery_timeout_seconds":-1`,
		`"catchup_freshness_seconds":-1`,
		`"catchup_idle_seconds":-1`,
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
	if got := cfg.CatchUpFreshness().Seconds(); got != 5 {
		t.Errorf("CatchUpFreshness=%v seconds, want 5", got)
	}
	if got := cfg.CatchUpIdle().Seconds(); got != 3 {
		t.Errorf("CatchUpIdle=%v seconds, want 3", got)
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
	cfg, err := Parse(layerEFConfig(`"recovery_timeout_seconds":60,"catchup_freshness_seconds":9,"catchup_idle_seconds":7,"redis_cursor_ttl_seconds":3600,"redis_snapshot_interval_seconds":45,"redis_snapshot_generation_ttl_seconds":3600`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.RecoveryTimeout().Seconds(); got != 60 {
		t.Errorf("RecoveryTimeout=%v, want 60s", got)
	}
	if got := cfg.CatchUpFreshness().Seconds(); got != 9 {
		t.Errorf("CatchUpFreshness=%v, want 9s", got)
	}
	if got := cfg.CatchUpIdle().Seconds(); got != 7 {
		t.Errorf("CatchUpIdle=%v, want 7s", got)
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

func TestParseRejectsSnapshotTTLNotLongerThanInterval(t *testing.T) {
	if _, err := Parse(layerEFConfig(`"redis_snapshot_interval_seconds":60,"redis_snapshot_generation_ttl_seconds":60`)); err == nil {
		t.Fatal("snapshot generation TTL equal to interval was accepted")
	}
}
