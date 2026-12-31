package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	"stack-atlas-engine/internal/platform/config"
)

// BuildTLSConfig constructs a *tls.Config from KafkaTLSConfig.
// Returns (nil, nil) when TLS is disabled.
func BuildTLSConfig(cfg config.KafkaTLSConfig) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // Explicitly opt-in for dev/test environments.
	}

	if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read Kafka TLS CA file %q: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse Kafka TLS CA file %q: no valid PEM certificates found", caFile)
		}
		tlsCfg.RootCAs = pool
	}

	return tlsCfg, nil
}

// BuildSASLMechanism constructs a kafka-go sasl.Mechanism from KafkaSASLConfig.
// Supports PLAIN, SCRAM-SHA-256, and SCRAM-SHA-512. Returns (nil, nil) when unset.
func BuildSASLMechanism(cfg config.KafkaSASLConfig) (sasl.Mechanism, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	mech := strings.ToUpper(strings.TrimSpace(cfg.Mechanism))
	switch mech {
	case "":
		return nil, nil
	case "PLAIN":
		return plain.Mechanism{
			Username: cfg.Username,
			Password: cfg.Password,
		}, nil
	case "SCRAM-SHA-256":
		return scram.Mechanism(scram.SHA256, cfg.Username, cfg.Password)
	case "SCRAM-SHA-512":
		return scram.Mechanism(scram.SHA512, cfg.Username, cfg.Password)
	default:
		return nil, fmt.Errorf("unsupported Kafka SASL mechanism %q", cfg.Mechanism)
	}
}
