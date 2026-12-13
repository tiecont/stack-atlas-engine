# Stack Atlas Engine

The Engine is the Go execution plane for learner workloads. This repository is
independent of the API and Web repositories.

## Worker runtime and configuration

`go run ./cmd/worker` starts the worker process, writes JSON logs to stdout,
and stops cleanly on SIGINT or SIGTERM. See [`.env.example`](.env.example) for a
complete local configuration template (zero secrets).

- `ENGINE_LOG_LEVEL`: `debug`, `info`, `warn`, or `error` (default: `info`).
- `ENGINE_SHUTDOWN_TIMEOUT`: bounded drain duration on shutdown (default: `10s`).
- `ENGINE_IDEMPOTENCY_MAX_ENTRIES`: bounded in-memory `submission_id` dedup size (default: `1024`).
- `ENGINE_IDEMPOTENCY_TTL`: in-memory `submission_id` dedup TTL (default: `15m`).
- `ENGINE_METRICS_ADDR`: optional HTTP listen address (for example `:9090`) exposing `GET /healthz`, `GET /readyz`, and `GET /metrics` in Prometheus text format. Disabled when unset.
- `ENGINE_SANDBOX_STDLIB_CACHE_DIR`: optional read-only pre-warmed Go stdlib `GOCACHE` directory copied into each isolated job workspace.
- `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK`: boolean (default `false`); only permits process-group fallback without Linux network/user namespaces when unprivileged userns is blocked by the host kernel.

When `ENGINE_KAFKA_BROKERS` is unset, the worker runs in idle signal-waiting
mode (while still serving `/healthz`, `/readyz`, and `/metrics` if
`ENGINE_METRICS_ADDR` is set). When configured, `ENGINE_KAFKA_GROUP_ID`,
`ENGINE_KAFKA_REQUEST_TOPIC`, `ENGINE_KAFKA_RESULT_TOPIC`, and
`ENGINE_KAFKA_QUARANTINE_TOPIC` are required (`ENGINE_KAFKA_RETRY_BACKOFF`
defaults to `250ms`).

## Go sandbox runner

`internal/runner/gosandbox` implements `execution.Runner` for `go_test` jobs:

- Materializes each job into a fresh ephemeral workspace (`os.MkdirTemp`) with strict relative-path and symlink-escape validation, and deletes it on every exit, timeout, or cancellation path.
- Runs `go test -json -vet=off -count=1 -- <entry_package>` with direct argv (never shell interpolation) and a stripped environment (`GOPROXY=off`, `GOSUMDB=off`, `CGO_ENABLED=0`, zero host/cloud credentials).
- Enforces Linux `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC` namespace isolation (fail-closed by default), process-group termination (`Setpgid` + `SIGKILL` to `-pgid`), `RLIMIT_AS` / `RLIMIT_CPU` / `RLIMIT_FSIZE` / `RLIMIT_NPROC`, `GOMEMLIMIT`, `GOMAXPROCS`, and strict `MaxOutputBytes` stream bounding.
- Classifies outcomes into `PASSED`, `FAILED`, `COMPILE_ERROR`, `RUNTIME_ERROR`, and `TIMEOUT` while populating `TestSummary`.

## Commands and CI checks

`Makefile` owns the canonical developer commands:

- `make fmt-check` — read-only `gofmt` verification.
- `make test` / `make test-race` — unit and `integration/sandbox` tests.
- `make vet` — `go vet ./...`.
- `make build` — compiles `bin/worker`.
- `make module-check` — verifies zero dependency on `stack-atlas-api` or `stack-atlas-web`.
- `make hygiene` / `bash scripts/verify-repo-hygiene.sh` — blocks tracked build outputs, secrets, archives, scratch files, and files over 5 MiB.
- `make check-ci` — runs all CI verification checks without requiring live Kafka or sibling checkouts.

The multi-stage `Dockerfile` builds a non-root (`10001:10001`) runtime image with
a pinned Go toolchain, pre-warmed stdlib cache, and `/healthz` check.

## Operations and releases

- [Operations Runbook](docs/operations/operations-runbook.md) — Linux namespace prerequisites, Kafka/Redpanda topics and DLQ triage/replay, `/healthz` / `/readyz` / `/metrics` alerts, graceful drain, and incident recovery.
- [Execution Contract Boundary](docs/execution-contract-boundary.md) — domain/wire separation, at-least-once offset policy, and security guarantees.
- [Changelog](CHANGELOG.md) — release history (`v1.0.0`).
