# Execution readiness

For the domain/wire distinction, processing policy, fixture strategy, and
security requirements, see [the execution contract boundary](../execution-contract-boundary.md).

Engine remains an independent Go module and execution plane. CI checks Go
formatting, race-enabled unit and multi-runtime sandbox integration tests,
`go vet`, `govulncheck`, worker compilation, Docker smoke verification, and
that its module graph contains no API or Web module dependency. Ordinary CI
checks do not require sibling checkouts, PostgreSQL, or live Kafka brokers.

## Domain, contract, and runtime architecture

- `internal/execution` owns internal domain job/result semantics, forbidden
  learner test filename checks, runtime/mode pair validation, W3C trace context
  propagation, and failure classification.
- `internal/contracts/executionv1` owns strict exact-key V1.1 wire codecs for
  `execution.requested.v1`, `execution.result.v1`, and `execution.dlq.v1`,
  including `MaxOutputBytesLimit = 262,144` per-stream output budgeting,
  JSON-bounded UTF-8 truncation within `MaxEventBytes = 1,048,576`, child W3C
  `traceparent` span generation, and underscore/hyphen Kafka header interop.
- `internal/runner/isolation` owns hardened Linux `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC | CLONE_NEWPID | CLONE_NEWNS`
  sandboxing, `PR_SET_NO_NEW_PRIVS`, zero capability drop, read-only bind
  mounts, optional cgroups v2 per-job sub-cgroups, and symlink-safe ephemeral
  workspaces shared across `gosandbox`, `pysandbox`, `nodesandbox`, and
  `sqlsandbox` via `internal/runner/registry`.
- `internal/platform/kafka` owns the bounded concurrent worker pool
  (`ENGINE_MAX_CONCURRENT_JOBS`, default `4`), per-partition ordered offset
  watermark commits, separate result-publish retries with exponential backoff
  and jitter, `Hash` partition balancing, TLS/SASL security, and terminal
  `SYSTEM_ERROR` emission alongside DLQ publication for decoded jobs hitting
  permanent platform failures.
- `internal/platform/observability` serves `/healthz`, live dependency-gated
  `/readyz` (sandbox namespace probe, Go stdlib cache, and Kafka reachability),
  and Prometheus `/metrics`.

## Fixture strategy

API owns the canonical versioned execution contracts, and Engine keeps an
independent byte-for-byte copy of each fixture under `test/fixtures/contracts/`
so Engine builds and tests cleanly without sibling checkouts:

- `test/fixtures/contracts/execution-requested-v1.json`
- `test/fixtures/contracts/execution-result-v1.json`
- `test/fixtures/contracts/execution-dlq-v1.json`

Codec tests validate canonical fixture round-trips, schema compliance,
unsupported versions/runtimes, malformed payloads, forbidden test filename
rejection, output overflow safety, ID preservation, and trace headers.
