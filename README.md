# Stack Atlas Engine

The Engine is the independent Go execution plane for untrusted learner workloads across Go, Python, JavaScript, and SQL. This repository builds and tests independently of the API and Web repositories.

## Worker runtime and configuration

`go run ./cmd/worker` starts the worker process, writes structured JSON logs to stdout, and stops cleanly on `SIGINT` or `SIGTERM` (exiting non-zero on fatal worker loop errors). See [`.env.example`](.env.example) for the complete local configuration template (zero secrets).

- `ENGINE_LOG_LEVEL`: `debug`, `info`, `warn`, or `error` (default: `info`).
- `ENGINE_SHUTDOWN_TIMEOUT`: bounded shutdown drain + cleanup grace window (default: `35s`, separating `30s` active job drain from `5s` cleanup grace).
- `ENGINE_MAX_CONCURRENT_JOBS`: bounded concurrent execution worker pool size with strict per-partition ordered offset watermark commits (default: `4`).
- `ENGINE_IDEMPOTENCY_MAX_ENTRIES`: bounded in-memory `submission_id` dedup size (default: `1024`).
- `ENGINE_IDEMPOTENCY_TTL`: in-memory `submission_id` dedup TTL (default: `15m`).
- `ENGINE_METRICS_ADDR`: optional HTTP listen address (Dockerfile defaults to `:18081`) exposing `GET /healthz`, live dependency-gated `GET /readyz`, and Prometheus `GET /metrics`.
- `ENGINE_SANDBOX_STDLIB_CACHE_DIR`: optional read-only pre-warmed Go stdlib `GOCACHE` directory seeded via fast read-only overlay.
- `ENGINE_SANDBOX_CGROUP_ROOT`: optional writable delegated cgroups v2 root directory for per-job `memory.max`, `pids.max`, `cpu.max`, and `cgroup.kill`.
- `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK`: boolean (default `false`); fail-closed unless explicitly enabled on dev/CI kernels that block unprivileged user namespaces.

When `ENGINE_KAFKA_BROKERS` is unset, the worker runs in idle signal-waiting mode while still serving `/healthz`, `/readyz`, and `/metrics` if `ENGINE_METRICS_ADDR` is set. When configured, `ENGINE_KAFKA_GROUP_ID` (default template `stack-atlas-engine-workers`), `ENGINE_KAFKA_REQUEST_TOPIC`, `ENGINE_KAFKA_RESULT_TOPIC`, and `ENGINE_KAFKA_QUARANTINE_TOPIC` are required (`ENGINE_KAFKA_RETRY_BACKOFF` defaults to `250ms`), with optional TLS (`ENGINE_KAFKA_TLS_*`) and SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` via `ENGINE_KAFKA_SASL_*`).

## Multi-runtime hardened sandboxes

`internal/runner/registry` dispatches Execution Contract V1.1 jobs across four hardened runtimes backed by shared `internal/runner/isolation`:

- `go` (`go_test`) — `internal/runner/gosandbox`: two-phase `go test -c` compilation (read-only stdlib cache overlay, `CGO_ENABLED=0`, `GOPROXY=off`) + framed `-test.v=test2json -test.paniconexit0` execution with read-only workspace mounts, anti-spoofing grader verification, and `Total > 0` enforcement.
- `python` (`python_unittest`) — `internal/runner/pysandbox`: isolated `python3 -I -B -m unittest discover -v` execution.
- `javascript` (`node_test`) — `internal/runner/nodesandbox`: isolated `node --max-old-space-size=... --test --test-reporter=tap` execution over explicit grader test files.
- `sql` (`sql_assert`) — `internal/runner/sqlsandbox`: ephemeral isolated `sqlite3 -safe -bail -batch` execution running `schema.sql`, `seed.sql`, learner `solution.sql`, and `assertions.json` / `tests.sql`.

All four sandboxes enforce fail-closed Linux `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC | CLONE_NEWPID | CLONE_NEWNS` isolation, private `/proc`, read-only bind mounts, `PR_SET_NO_NEW_PRIVS`, zero capabilities, PID-namespace atomic termination (killing even `setsid()`-detached grandchildren), POSIX `RLIMIT_*`, optional cgroups v2 per-job sub-cgroups, forbidden learner test filename rejection, and bounded UTF-8 output truncation (`MaxOutputBytesLimit = 262,144` bytes per stream, `MaxEventBytes = 1,048,576`).

## Commands and CI checks

`Makefile` owns the canonical developer commands:

- `make fmt-check` — read-only `gofmt` verification.
- `make test` / `make test-race` — unit, multi-runtime, and `integration/sandbox` tests.
- `make vet` — `go vet ./...`.
- `make build` — compiles `bin/worker`.
- `make module-check` — verifies zero dependency on `stack-atlas-api` or `stack-atlas-web`.
- `make hygiene` / `bash scripts/verify-repo-hygiene.sh` — blocks tracked build outputs, secrets, `.env.*` (except `.env.example`), archives (`*.tgz`, `*.zip`, `*.tar.gz`), scratch files, and files over 5 MiB.
- `make check-ci` — runs all CI verification checks without requiring live Kafka or sibling checkouts.

The multi-stage `Dockerfile` builds a non-root (`10001:10001`) runtime image with `tini`, pinned Go `1.27.5`, `python3`, `nodejs`, `sqlite`, pre-warmed read-only Go stdlib cache, and `/healthz` check on port `18081`.

## Operations and releases

- [Operations Runbook](docs/operations/operations-runbook.md) — Linux namespace/cgroups prerequisites, Kafka/Redpanda TLS/SASL, concurrent watermark commits, DLQ triage/replay, `/healthz` / `/readyz` / `/metrics` alerts, graceful drain, and incident recovery.
- [Execution Contract Boundary](docs/execution-contract-boundary.md) — V1.1 wire/domain separation, output budget guarantees, W3C child `traceparent` spans, at-least-once offset policy, and security guarantees.
- [Execution Readiness](docs/architecture/execution-readiness.md) — module boundaries, contract fixtures, and independent verification architecture.
- [Changelog](CHANGELOG.md) — release history.
