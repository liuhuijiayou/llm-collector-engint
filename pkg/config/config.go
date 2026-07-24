// Package config loads Lucario's runtime configuration from Kconf.
package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"git.corp.kuaishou.com/infra/infra-framework-go.git/kconf"
)

type Runtime struct {
	Bizdef                      string            `json:"bizdef"`
	KESSServiceName             string            `json:"kess_service_name"`
	KafkaTopic                  string            `json:"kafka_topic"`
	KafkaCommitBatchSize        int               `json:"kafka_commit_batch_size"`
	KafkaCommitIntervalSeconds  int               `json:"kafka_commit_interval_seconds"`
	KafkaPartitionQueueCapacity int               `json:"kafka_partition_queue_capacity"`
	RedisResource               string            `json:"redis_resource"`
	LeaderLeaseSeconds          int               `json:"leader_lease_seconds"`
	LeaderRenewSeconds          int               `json:"leader_renew_seconds"`
	K8SMap                      map[string]string `json:"k8s_map"`
	ExcludedDC                  string            `json:"excluded_dc"`
	DiscoveryK8S                *DiscoveryK8S     `json:"discovery_k8s"`
	HTTPPort                    int               `json:"-"`
	GRPCPort                    int               `json:"-"`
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
		return Runtime{}, fmt.Errorf("read Kconf %q: %w", key, err)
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
	var cfg Runtime
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return Runtime{}, fmt.Errorf("decode Kconf JSON: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return Runtime{}, fmt.Errorf("decode Kconf JSON: trailing data")
	}
	if cfg.KESSServiceName == "" || cfg.Bizdef == "" || cfg.KafkaTopic == "" || cfg.RedisResource == "" {
		return Runtime{}, fmt.Errorf("Kconf JSON has required empty fields")
	}
	if cfg.LeaderLeaseSeconds <= 0 || cfg.LeaderRenewSeconds <= 0 || cfg.LeaderLeaseSeconds <= cfg.LeaderRenewSeconds {
		return Runtime{}, fmt.Errorf("leader_lease_seconds must be greater than leader_renew_seconds, both positive")
	}
	if cfg.KafkaCommitBatchSize < 0 || cfg.KafkaCommitIntervalSeconds < 0 || cfg.KafkaPartitionQueueCapacity < 0 {
		return Runtime{}, fmt.Errorf("kafka commit batch size, interval, and partition queue capacity must not be negative")
	}
	if cfg.KafkaCommitBatchSize == 0 {
		cfg.KafkaCommitBatchSize = 1000
	}
	if cfg.KafkaCommitIntervalSeconds == 0 {
		cfg.KafkaCommitIntervalSeconds = 3
	}
	if cfg.KafkaPartitionQueueCapacity == 0 {
		cfg.KafkaPartitionQueueCapacity = 1000
	}
	return cfg, nil
}

func (c Runtime) Lease() time.Duration { return time.Duration(c.LeaderLeaseSeconds) * time.Second }
func (c Runtime) Renew() time.Duration { return time.Duration(c.LeaderRenewSeconds) * time.Second }
func (c Runtime) KafkaCommitInterval() time.Duration {
	return time.Duration(c.KafkaCommitIntervalSeconds) * time.Second
}

func envPort(name string) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	port, err := strconv.Atoi(value)
	if err != nil || port < 1024 || port > 65535 {
		return 0, fmt.Errorf("%s must be a port between 1024 and 65535", name)
	}
	return port, nil
}
