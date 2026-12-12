package config

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	LogLevelEnv                 = "ENGINE_LOG_LEVEL"
	ShutdownTimeoutEnv          = "ENGINE_SHUTDOWN_TIMEOUT"
	IdempotencyMaxEntriesEnv    = "ENGINE_IDEMPOTENCY_MAX_ENTRIES"
	IdempotencyTTLEnv           = "ENGINE_IDEMPOTENCY_TTL"
	MetricsAddrEnv              = "ENGINE_METRICS_ADDR"
	SandboxAllowHostFallbackEnv = "ENGINE_SANDBOX_ALLOW_HOST_FALLBACK"
	SandboxStdlibCacheDirEnv    = "ENGINE_SANDBOX_STDLIB_CACHE_DIR"
)

const (
	KafkaBrokersEnv         = "ENGINE_KAFKA_BROKERS"
	KafkaGroupIDEnv         = "ENGINE_KAFKA_GROUP_ID"
	KafkaRequestTopicEnv    = "ENGINE_KAFKA_REQUEST_TOPIC"
	KafkaResultTopicEnv     = "ENGINE_KAFKA_RESULT_TOPIC"
	KafkaQuarantineTopicEnv = "ENGINE_KAFKA_QUARANTINE_TOPIC"
	KafkaRetryBackoffEnv    = "ENGINE_KAFKA_RETRY_BACKOFF"
)

type Config struct {
	LogLevel                 slog.Level
	ShutdownTimeout          time.Duration
	IdempotencyMaxEntries    int
	IdempotencyTTL           time.Duration
	MetricsAddr              string
	SandboxAllowHostFallback bool
	SandboxStdlibCacheDir    string
	Kafka                    KafkaConfig
}

type KafkaConfig struct {
	Brokers         []string
	GroupID         string
	RequestTopic    string
	ResultTopic     string
	QuarantineTopic string
	RetryBackoff    time.Duration
}

func (c KafkaConfig) Enabled() bool {
	return len(c.Brokers) > 0
}

func (c KafkaConfig) Validate() error {
	if len(c.Brokers) == 0 {
		return fmt.Errorf("Kafka brokers are required")
	}
	for _, broker := range c.Brokers {
		if strings.TrimSpace(broker) == "" {
			return fmt.Errorf("Kafka broker address must not be blank")
		}
	}
	if strings.TrimSpace(c.GroupID) == "" {
		return fmt.Errorf("Kafka consumer group ID is required")
	}
	if strings.TrimSpace(c.RequestTopic) == "" || strings.TrimSpace(c.ResultTopic) == "" || strings.TrimSpace(c.QuarantineTopic) == "" {
		return fmt.Errorf("Kafka request, result, and quarantine topics are required")
	}
	if c.RetryBackoff <= 0 {
		return fmt.Errorf("Kafka retry backoff must be positive")
	}
	return nil
}

func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom reads configuration through lookup so parsing can be tested without
// mutating the process environment.
func LoadFrom(lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		return Config{}, fmt.Errorf("environment lookup must not be nil")
	}

	value, ok := lookup(LogLevelEnv)
	if !ok || strings.TrimSpace(value) == "" {
		value = "info"
	}

	level, err := parseLogLevel(value)
	if err != nil {
		return Config{}, err
	}
	shutdownTimeout, err := parsePositiveDuration(lookup, ShutdownTimeoutEnv, 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	idempotencyMaxEntries, err := parsePositiveInt(lookup, IdempotencyMaxEntriesEnv, 1024)
	if err != nil {
		return Config{}, err
	}
	idempotencyTTL, err := parsePositiveDuration(lookup, IdempotencyTTLEnv, 15*time.Minute)
	if err != nil {
		return Config{}, err
	}
	metricsAddr, err := parseOptionalListenAddr(lookup, MetricsAddrEnv)
	if err != nil {
		return Config{}, err
	}
	allowHostFallback, err := parseOptionalBool(lookup, SandboxAllowHostFallbackEnv, false)
	if err != nil {
		return Config{}, err
	}
	stdlibCacheDir := envValue(lookup, SandboxStdlibCacheDirEnv)
	kafkaConfig, err := loadKafkaConfig(lookup)
	if err != nil {
		return Config{}, err
	}
	return Config{
		LogLevel:                 level,
		ShutdownTimeout:          shutdownTimeout,
		IdempotencyMaxEntries:    idempotencyMaxEntries,
		IdempotencyTTL:           idempotencyTTL,
		MetricsAddr:              metricsAddr,
		SandboxAllowHostFallback: allowHostFallback,
		SandboxStdlibCacheDir:    stdlibCacheDir,
		Kafka:                    kafkaConfig,
	}, nil
}

func loadKafkaConfig(lookup func(string) (string, bool)) (KafkaConfig, error) {
	brokersValue, _ := lookup(KafkaBrokersEnv)
	var brokers []string
	if strings.TrimSpace(brokersValue) != "" {
		for _, broker := range strings.Split(brokersValue, ",") {
			broker = strings.TrimSpace(broker)
			if broker == "" {
				return KafkaConfig{}, fmt.Errorf("invalid %s: broker list contains a blank address", KafkaBrokersEnv)
			}
			brokers = append(brokers, broker)
		}
	}

	backoff, err := parsePositiveDuration(lookup, KafkaRetryBackoffEnv, 250*time.Millisecond)
	if err != nil {
		return KafkaConfig{}, err
	}

	return KafkaConfig{
		Brokers:         slices.Clone(brokers),
		GroupID:         envValue(lookup, KafkaGroupIDEnv),
		RequestTopic:    envValue(lookup, KafkaRequestTopicEnv),
		ResultTopic:     envValue(lookup, KafkaResultTopicEnv),
		QuarantineTopic: envValue(lookup, KafkaQuarantineTopicEnv),
		RetryBackoff:    backoff,
	}, nil
}

func parsePositiveDuration(lookup func(string) (string, bool), key string, defaultVal time.Duration) (time.Duration, error) {
	value, ok := lookup(key)
	if !ok || strings.TrimSpace(value) == "" {
		return defaultVal, nil
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("invalid %s %q: want a positive duration", key, value)
	}
	return parsed, nil
}

func parsePositiveInt(lookup func(string) (string, bool), key string, defaultVal int) (int, error) {
	value, ok := lookup(key)
	if !ok || strings.TrimSpace(value) == "" {
		return defaultVal, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("invalid %s %q: want a positive integer", key, value)
	}
	return parsed, nil
}

func envValue(lookup func(string) (string, bool), key string) string {
	value, _ := lookup(key)
	return strings.TrimSpace(value)
}

func parseOptionalListenAddr(lookup func(string) (string, bool), key string) (string, error) {
	value, ok := lookup(key)
	if !ok || strings.TrimSpace(value) == "" {
		return "", nil
	}
	addr := strings.TrimSpace(value)
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid %s %q: %w", key, value, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return "", fmt.Errorf("invalid %s %q: port must be 0..65535", key, value)
	}
	return addr, nil
}

func parseOptionalBool(lookup func(string) (string, bool), key string, defaultVal bool) (bool, error) {
	value, ok := lookup(key)
	if !ok || strings.TrimSpace(value) == "" {
		return defaultVal, nil
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: want a boolean", key, value)
	}
	return parsed, nil
}

func parseLogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid %s %q: want debug, info, warn, or error", LogLevelEnv, value)
	}
}
