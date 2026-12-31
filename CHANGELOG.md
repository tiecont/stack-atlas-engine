# Changelog

All notable changes to `stack-atlas-engine` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - 2026-12-31

### Added

- **Multi-Runtime Sandboxed Execution (`internal/runner/{isolation,registry,gosandbox,pysandbox,nodesandbox,sqlsandbox}`):**
  - `registry.Runner` dispatching `go` (`go_test`), `python` (`python_unittest`), `javascript` (`node_test`), and `sql` (`sql_assert`) workloads, wired into `cmd/worker/main.go`.
  - Shared `internal/runner/isolation` engine enforcing `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC | CLONE_NEWPID | CLONE_NEWNS`, private mounts (`MS_REC | MS_PRIVATE`), private `/proc`, read-only bind mounts, complete capability drop, `PR_SET_NO_NEW_PRIVS`, atomic PID-namespace teardown (terminating `setsid()`-detached grandchildren), and optional cgroups v2 per-job sub-cgroups (`ENGINE_SANDBOX_CGROUP_ROOT`).
- **Execution Contract V1.1 & Canonical DLQ Fixture (`internal/contracts/executionv1`, `test/fixtures/contracts/execution-dlq-v1.json`):**
  - Strict runtime/mode pair validation, forbidden learner test filename rejection (`*_test.go`, `test_*.py`, `*_test.py`, `*.test.js`, `*.spec.js`, `*.test.mjs`), UTF-8/empty-segment `entry_package` validation, and canonical `execution-dlq-v1.json` schema validation & round-trip tests.
  - Output byte budget hardening (`MaxOutputBytesLimit = 262,144` per stream, clean UTF-8 rune-boundary truncation before/during JSON marshaling so `EncodeResult` never overflows `MaxEventBytes = 1,048,576`).
  - W3C child `traceparent` span ID derivation and dual underscore/hyphen Kafka header extraction (emitting underscore `event_id`, `correlation_id`, `causation_id`, `traceparent`).
- **Kafka Reliability, Concurrency & Security (`internal/platform/kafka`, `config`, `observability`, `app`):**
  - Bounded concurrent worker pool (`ENGINE_MAX_CONCURRENT_JOBS`, default `4`) with per-partition ordered offset commit watermark tracking.
  - Separated result-publish retries (exponential backoff with jitter) without re-executing sandboxes, `&kafkago.Hash{}` partitioning, `MaxAttempts: 3`, and expanded transient broker/rebalance error classification.
  - Terminal `SYSTEM_ERROR` result emission alongside DLQ publication for decoded jobs hitting `permanent_platform` failures.
  - Kafka TLS 1.2+ (`ENGINE_KAFKA_TLS_*`) and SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` via `ENGINE_KAFKA_SASL_*`).
  - Live `/readyz` checks (sandbox namespace probe, Go stdlib cache, Kafka reachability), `engine_dlq_published_total{failure_class}` and `engine_queue_wait_seconds` metrics, per-job structured `slog` logs, `35s` default shutdown timeout separating job drain from cleanup grace, and non-zero exit (`os.Exit(1)`) on fatal worker loop errors.
- **Enterprise Container, CI & Hygiene:**
  - Updated `Dockerfile` with `tini`, `python3`, `nodejs`, `sqlite`, `-ldflags` version stamping, non-root `10001:10001`, and `:18081` metrics/healthcheck port.
  - Updated `.github/workflows/ci.yml` with concurrency cancellation, job timeouts, container smoke test, and GHCR publish job.
  - Hardened `scripts/verify-repo-hygiene.sh` to block `.env.*` (except `.env.example`) and `*.tgz`.

### Security

- Two-phase Go grading (`go test -c` + `./grader.test -test.v=test2json -test.paniconexit0`) with read-only stdlib cache overlay, read-only Phase 2 workspace bind mount, strict `0x16` test2json framing verification, `Total > 0` enforcement before `PASSED`, and clean exit-status/signal classification replacing fragile substring crash checks.

## [1.0.0] - 2026-12-13

### Added

- Initial `stack-atlas-engine` release: execution domain model, V1 Go contract codecs, Go sandbox runner, sequential Kafka transport/consumer, idempotency guard, observability HTTP server, Dockerfile, CI, and operations runbook.
