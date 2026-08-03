package config

import (
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	cfg, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":15,"leader_renew_seconds":5,"k8s_map":{"cluster-a":"<KUBECONFIG_YAML>"},"excluded_dc":"SH","discovery_k8s":{"port_env_key":"AUTO_PORT4"}}`)
	if err != nil || cfg.MetricsRetention() != 10*time.Minute || cfg.LeaderLeaseSeconds != 15 || cfg.LeaderRenewSeconds != 5 || cfg.K8SMap["cluster-a"] != "<KUBECONFIG_YAML>" || cfg.ExcludedDC != "SH" || cfg.DiscoveryPortEnvKey() != "AUTO_PORT4" {
		t.Fatalf("Parse() = %+v, %v", cfg, err)
	}
	if (Runtime{}).DiscoveryPortEnvKey() != "AUTO_PORT3" {
		t.Fatal("default discovery port key is not AUTO_PORT3")
	}
}

func TestParseShortLeaderLease(t *testing.T) {
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":4,"leader_renew_seconds":1}`); err != nil {
		t.Fatalf("valid short leader lease rejected: %v", err)
	}
}

func TestParseRequiresKafkaPartitionCount(t *testing.T) {
	_, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":15,"leader_renew_seconds":5}`)
	if err == nil || !strings.Contains(err.Error(), "kafka_partition_count") {
		t.Fatalf("missing kafka_partition_count error = %v", err)
	}
}

func TestParseRejectsUnknownFieldsAndTrailingData(t *testing.T) {
	const valid = `{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":15,"leader_renew_seconds":5}`
	for _, raw := range []string{
		`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":15,"leader_renew_seconds":5,"leader_renew_second":5}`,
		`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"kafka_group":"lucario","redis_resource":"redis","engine_metrics_retention_seconds":600,"leader_lease_seconds":15,"leader_renew_seconds":5}`,
		valid + `{}`,
	} {
		if _, err := Parse(raw); err == nil {
			t.Fatalf("Parse(%q) accepted invalid JSON", raw)
		}
	}
}

func TestParseRequiresMetricsRetention(t *testing.T) {
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`); err == nil {
		t.Fatal("missing engine metrics retention accepted")
	}
}

func TestParseRejectsMetricsRetentionOverflow(t *testing.T) {
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_count":4,"redis_resource":"redis","engine_metrics_retention_seconds":9223372037,"leader_lease_seconds":15,"leader_renew_seconds":5}`); err == nil {
		t.Fatal("overflowing engine metrics retention accepted")
	}
}
