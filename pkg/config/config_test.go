package config

import "testing"

func TestParse(t *testing.T) {
	cfg, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5,"k8s_map":{"cluster-a":"<KUBECONFIG_YAML>"},"excluded_dc":"SH","discovery_k8s":{"port_env_key":"AUTO_PORT4"}}`)
	if err != nil || cfg.LeaderLeaseSeconds != 15 || cfg.LeaderRenewSeconds != 5 || cfg.KafkaCommitBatchSize != 1000 || cfg.KafkaCommitIntervalSeconds != 3 || cfg.KafkaPartitionQueueCapacity != 1000 || cfg.K8SMap["cluster-a"] != "<KUBECONFIG_YAML>" || cfg.ExcludedDC != "SH" || cfg.DiscoveryPortEnvKey() != "AUTO_PORT4" {
		t.Fatalf("Parse() = %+v, %v", cfg, err)
	}
	if (Runtime{}).DiscoveryPortEnvKey() != "AUTO_PORT3" {
		t.Fatal("default discovery port key is not AUTO_PORT3")
	}
}

func TestParseKafkaConfig(t *testing.T) {
	cfg, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_commit_batch_size":25,"kafka_commit_interval_seconds":7,"kafka_partition_queue_capacity":50,"redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`)
	if err != nil || cfg.KafkaCommitBatchSize != 25 || cfg.KafkaCommitIntervalSeconds != 7 || cfg.KafkaPartitionQueueCapacity != 50 {
		t.Fatalf("Parse() = %+v, %v", cfg, err)
	}
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_commit_batch_size":-1,"redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`); err == nil {
		t.Fatal("negative Kafka commit configuration accepted")
	}
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_partition_queue_capacity":-1,"redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`); err == nil {
		t.Fatal("negative Kafka partition queue capacity accepted")
	}
	if _, err := Parse(`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","redis_resource":"redis","leader_lease_seconds":4,"leader_renew_seconds":1}`); err != nil {
		t.Fatalf("valid short leader lease rejected: %v", err)
	}
}

func TestParseRejectsUnknownFieldsAndTrailingData(t *testing.T) {
	const valid = `{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`
	for _, raw := range []string{
		`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5,"leader_renew_second":5}`,
		`{"kess_service_name":"lucario","bizdef":"infra","kafka_topic":"events","kafka_group":"lucario","redis_resource":"redis","leader_lease_seconds":15,"leader_renew_seconds":5}`,
		valid + `{}`,
	} {
		if _, err := Parse(raw); err == nil {
			t.Fatalf("Parse(%q) accepted invalid JSON", raw)
		}
	}
}
