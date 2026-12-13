# Changelog

All notable changes to `stack-atlas-engine` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-13

### Added

- **Execution Domain & Failure Classification (`internal/execution`):**
  - Core `Job`, `Result`, `TestSummary`, `Outcome`, `Status`, `Limits`, and `Runner` abstractions.
  - Explicit failure classification (`invalid_contract`, `transient_platform`, `learner`, `permanent_platform`) and retry/quarantine policy mapping.
- **Execution Event Contract v1 Codecs (`internal/contracts/executionv1`):**
  - Strict exact-key JSON codecs for `execution.requested.v1`, `execution.result.v1`, and `execution.dlq.v1`.
  - Envelope, UUID, bounded length, UTF-8, `traceparent`, `correlation_id`, and `causation_id` validation and propagation.
  - Self-contained contract fixtures in `test/fixtures/contracts/` with no sibling repository dependency.
- **Hardened Go Sandbox Runner (`internal/runner/gosandbox`):**
  - Ephemeral per-job workspace materialization with strict relative-path and symlink-escape validation and guaranteed cleanup on every exit path.
  - Direct-argv `go test -json -vet=off -count=1` execution (no shell interpolation) with stripped environment (`GOPROXY=off`, `GOSUMDB=off`, `CGO_ENABLED=0`).
  - Fail-closed Linux `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC` namespace isolation (`ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false` default), process-group `SIGKILL`, `RLIMIT_AS` / `RLIMIT_CPU` / `RLIMIT_FSIZE` / `RLIMIT_NPROC`, `GOMEMLIMIT`, `GOMAXPROCS`, and strict output byte truncation.
  - Pre-warmed read-only Go stdlib `GOCACHE` support (`ENGINE_SANDBOX_STDLIB_CACHE_DIR`) and `integration/sandbox` test coverage.
- **Kafka/Redpanda Worker & Lifecycle (`internal/platform/kafka`, `internal/app`, `cmd/worker`):**
  - Sequential at-least-once consumer/publisher transport (`segmentio/kafka-go`) committing request offsets only after durable result or DLQ publication.
  - Bounded in-memory `submission_id` deduplication guard (`ENGINE_IDEMPOTENCY_MAX_ENTRIES`, `ENGINE_IDEMPOTENCY_TTL`).
  - Idle signal-waiting mode when `ENGINE_KAFKA_BROKERS` is unset and bounded graceful drain on `SIGINT`/`SIGTERM` via `ENGINE_SHUTDOWN_TIMEOUT`.
- **Configuration, Logging, & Observability (`internal/platform/config`, `logging`, `observability`):**
  - Validated `ENGINE_*` environment configuration loader (`Load` / `LoadFrom`) and structured JSON stdout logging.
  - Optional HTTP observability server (`ENGINE_METRICS_ADDR`) exposing `GET /healthz`, `GET /readyz`, and Prometheus `GET /metrics` (`engine_executions_total`, `engine_execution_duration_seconds`, `engine_execution_timeouts_total`, `engine_publish_failures_total`, `engine_cleanup_failures_total`, `engine_active_jobs`, `engine_sandbox_startup_seconds`).
- **Containerization, CI, & Operations Documentation:**
  - Multi-stage `Dockerfile` producing a non-root (`10001:10001`) runtime image with pinned Go `1.27.5`, pre-warmed stdlib cache, and `/healthz` check.
  - `Makefile` canonical checks (`make check-ci`), `govulncheck` CI gate, and `scripts/verify-repo-hygiene.sh`.
  - `.env.example`, `docs/operations/operations-runbook.md`, and `CHANGELOG.md`.
