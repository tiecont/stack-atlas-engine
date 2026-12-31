package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLoadFromLogLevel(t *testing.T) {
	tests := []struct {
		name  string
		value string
		set   bool
		want  slog.Level
	}{
		{name: "default", want: slog.LevelInfo},
		{name: "debug", value: "debug", set: true, want: slog.LevelDebug},
		{name: "case and whitespace", value: " WARN ", set: true, want: slog.LevelWarn},
		{name: "warning alias", value: "warning", set: true, want: slog.LevelWarn},
		{name: "error", value: "error", set: true, want: slog.LevelError},
		{name: "blank uses default", value: "  ", set: true, want: slog.LevelInfo},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := LoadFrom(func(key string) (string, bool) {
				if key == LogLevelEnv {
					return tt.value, tt.set
				}
				return "", false
			})
			if err != nil {
				t.Fatalf("LoadFrom() error = %v", err)
			}
			if cfg.LogLevel != tt.want {
				t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, tt.want)
			}
		})
	}
}

func TestLoadFromKafkaConfig(t *testing.T) {
	values := map[string]string{
		KafkaBrokersEnv:         " kafka-1:9092, kafka-2:9092 ",
		KafkaGroupIDEnv:         "engine-workers",
		KafkaRequestTopicEnv:    "execution-requests",
		KafkaResultTopicEnv:     "execution-results",
		KafkaQuarantineTopicEnv: "execution-quarantine",
		KafkaRetryBackoffEnv:    "750ms",
	}
	cfg, err := LoadFrom(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatalf("LoadFrom() error = %v", err)
	}
	want := KafkaConfig{
		Brokers:         []string{"kafka-1:9092", "kafka-2:9092"},
		GroupID:         "engine-workers",
		RequestTopic:    "execution-requests",
		ResultTopic:     "execution-results",
		QuarantineTopic: "execution-quarantine",
		RetryBackoff:    750 * time.Millisecond,
	}
	if cfg.Kafka.Brokers[0] != want.Brokers[0] || cfg.Kafka.Brokers[1] != want.Brokers[1] {
		t.Errorf("Brokers = %v, want %v", cfg.Kafka.Brokers, want.Brokers)
	}
	if cfg.Kafka.GroupID != want.GroupID || cfg.Kafka.RequestTopic != want.RequestTopic || cfg.Kafka.ResultTopic != want.ResultTopic || cfg.Kafka.QuarantineTopic != want.QuarantineTopic || cfg.Kafka.RetryBackoff != want.RetryBackoff {
		t.Errorf("Kafka config = %+v, want %+v", cfg.Kafka, want)
	}
	if err := cfg.Kafka.Validate(); err != nil {
		t.Errorf("Kafka.Validate() error = %v", err)
	}
}

func TestLoadFromRejectsInvalidKafkaConfig(t *testing.T) {
	tests := []struct {
		name  string
		value string
		key   string
	}{
		{name: "blank broker entry", key: KafkaBrokersEnv, value: "broker:9092, "},
		{name: "invalid retry backoff", key: KafkaRetryBackoffEnv, value: "0s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadFrom(func(key string) (string, bool) {
				return tt.value, key == tt.key
			})
			if err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Fatalf("LoadFrom() error = %v, want error naming %s", err, tt.key)
			}
		})
	}
}

func TestKafkaConfigValidateRequiresConnectionAndTopics(t *testing.T) {
	if err := (KafkaConfig{}).Validate(); err == nil {
		t.Fatal("Validate() accepted an empty Kafka config")
	}
}

func TestLoadFromRejectsInvalidLogLevel(t *testing.T) {
	_, err := LoadFrom(func(string) (string, bool) { return "verbose", true })
	if err == nil || !strings.Contains(err.Error(), LogLevelEnv) {
		t.Fatalf("LoadFrom() error = %v, want an error naming %s", err, LogLevelEnv)
	}
}

func TestLoadFromRejectsNilLookup(t *testing.T) {
	if _, err := LoadFrom(nil); err == nil {
		t.Fatal("LoadFrom(nil) succeeded, want an error")
	}
}

func TestLoadFromWorkerRuntimeSettings(t *testing.T) {
	cfg, err := LoadFrom(func(key string) (string, bool) {
		switch key {
		case ShutdownTimeoutEnv:
			return "5s", true
		case IdempotencyMaxEntriesEnv:
			return "2048", true
		case IdempotencyTTLEnv:
			return "30m", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("LoadFrom() error = %v", err)
	}
	if cfg.ShutdownTimeout != 5*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 5s", cfg.ShutdownTimeout)
	}
	if cfg.IdempotencyMaxEntries != 2048 {
		t.Errorf("IdempotencyMaxEntries = %d, want 2048", cfg.IdempotencyMaxEntries)
	}
	if cfg.IdempotencyTTL != 30*time.Minute {
		t.Errorf("IdempotencyTTL = %v, want 30m", cfg.IdempotencyTTL)
	}
	if cfg.Kafka.Enabled() {
		t.Errorf("Kafka.Enabled() = true when brokers unset")
	}

	for _, bad := range []struct {
		key string
		val string
	}{
		{key: ShutdownTimeoutEnv, val: "0s"},
		{key: IdempotencyMaxEntriesEnv, val: "0"},
		{key: IdempotencyTTLEnv, val: "-1m"},
		{key: MetricsAddrEnv, val: "not-a-host-port"},
		{key: MetricsAddrEnv, val: ":99999"},
		{key: SandboxAllowHostFallbackEnv, val: "not-a-bool"},
	} {
		if _, err := LoadFrom(func(k string) (string, bool) {
			return bad.val, k == bad.key
		}); err == nil {
			t.Errorf("LoadFrom(%s=%q) succeeded, want error", bad.key, bad.val)
		}
	}
}

func TestLoadFromObservabilityAndSandboxSettings(t *testing.T) {
	cfg, err := LoadFrom(func(key string) (string, bool) {
		switch key {
		case MetricsAddrEnv:
			return " :9090 ", true
		case SandboxAllowHostFallbackEnv:
			return "true", true
		case SandboxStdlibCacheDirEnv:
			return " /opt/stack-atlas/go-stdlib-cache ", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("LoadFrom() error = %v", err)
	}
	if cfg.MetricsAddr != ":9090" {
		t.Errorf("MetricsAddr = %q, want :9090", cfg.MetricsAddr)
	}
	if !cfg.SandboxAllowHostFallback {
		t.Errorf("SandboxAllowHostFallback = false, want true")
	}
	if cfg.SandboxStdlibCacheDir != "/opt/stack-atlas/go-stdlib-cache" {
		t.Errorf("SandboxStdlibCacheDir = %q", cfg.SandboxStdlibCacheDir)
	}
}

func TestLoadFromEnterpriseDefaultsAndKafkaTLSSASL(t *testing.T) {
	defaults, err := LoadFrom(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("LoadFrom(defaults) error = %v", err)
	}
	if defaults.ShutdownTimeout != 35*time.Second {
		t.Errorf("default ShutdownTimeout = %v, want 35s", defaults.ShutdownTimeout)
	}
	if defaults.MaxConcurrentJobs != 4 {
		t.Errorf("default MaxConcurrentJobs = %d, want 4", defaults.MaxConcurrentJobs)
	}

	values := map[string]string{
		MaxConcurrentJobsEnv:          "8",
		SandboxCgroupRootEnv:          "/sys/fs/cgroup/engine-jobs",
		KafkaBrokersEnv:               "redpanda:9092",
		KafkaGroupIDEnv:               "stack-atlas-engine-workers",
		KafkaRequestTopicEnv:          "execution.requested.v1",
		KafkaResultTopicEnv:           "execution.result.v1",
		KafkaQuarantineTopicEnv:       "execution.dlq.v1",
		KafkaTLSEnabledEnv:            "true",
		KafkaTLSCAFileEnv:             "/etc/certs/ca.pem",
		KafkaTLSInsecureSkipVerifyEnv: "false",
		KafkaSASLMechanismEnv:         "scram-sha-256",
		KafkaSASLUsernameEnv:          "engine-svc",
		KafkaSASLPasswordEnv:          "super-secret",
	}
	cfg, err := LoadFrom(func(k string) (string, bool) {
		v, ok := values[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("LoadFrom(TLS+SASL) error = %v", err)
	}
	if cfg.MaxConcurrentJobs != 8 || cfg.SandboxCgroupRoot != "/sys/fs/cgroup/engine-jobs" {
		t.Errorf("unexpected runtime settings: %+v", cfg)
	}
	if !cfg.Kafka.TLS.Enabled || cfg.Kafka.TLS.CAFile != "/etc/certs/ca.pem" {
		t.Errorf("unexpected TLS config: %+v", cfg.Kafka.TLS)
	}
	if cfg.Kafka.SASL.Mechanism != "SCRAM-SHA-256" || cfg.Kafka.SASL.Username != "engine-svc" || cfg.Kafka.SASL.Password != "super-secret" {
		t.Errorf("unexpected SASL config: %+v", cfg.Kafka.SASL)
	}
	if err := cfg.Kafka.Validate(); err != nil {
		t.Fatalf("Kafka.Validate() error = %v", err)
	}

	for _, tc := range []map[string]string{
		{KafkaSASLMechanismEnv: "GSSAPI", KafkaSASLUsernameEnv: "u", KafkaSASLPasswordEnv: "p"},
		{KafkaSASLMechanismEnv: "PLAIN", KafkaSASLUsernameEnv: "u"},
		{KafkaSASLUsernameEnv: "u", KafkaSASLPasswordEnv: "p"},
		{KafkaTLSCAFileEnv: "/etc/ca.pem"},
		{MaxConcurrentJobsEnv: "0"},
	} {
		if _, err := LoadFrom(func(k string) (string, bool) {
			v, ok := tc[k]
			return v, ok
		}); err == nil {
			t.Errorf("expected error for invalid config %+v", tc)
		}
	}
}
