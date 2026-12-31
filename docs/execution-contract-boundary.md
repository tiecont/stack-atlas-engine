# Execution contract boundary

## Ownership and data flow

`internal/execution` is the Engine's internal domain model. It contains the job
and normalized result fields needed by orchestration, the `Runner` interface,
trace context metadata, and failure classification. These types are not Kafka
wire models, and the domain package does not import Kafka or a transport
library.

The implemented boundary is:

```text
Kafka record -> executionv1.Codec.DecodeRequest -> execution.Job -> registry.Runner (go/python/javascript/sql)
runner result -> execution.Result -> executionv1.Codec.EncodeResult -> Kafka record (Hash keyed by submission_id)
```

`internal/platform/kafka` owns the raw record adapter, codec seams, concurrent
worker pool, and per-partition ordered watermark committer. `internal/contracts/executionv1`
owns exact-key Execution Contract V1.1 wire validation, child W3C `traceparent`
span derivation, and canonical fixture compliance:

- **Supported `(runtime, grader_spec.mode)` pairs:** `("go", "go_test")`,
  `("python", "python_unittest")`, `("javascript", "node_test")`, and
  `("sql", "sql_assert")`.
- **Output byte budget:** `MaxEventBytes = 1,048,576`, `MaxOutputBytesLimit = 262,144`
  per stream (min `1,024`, default `65,536`). `EncodeResult` truncates UTF-8
  cleanly on rune boundaries before and during JSON serialization so emitted
  result events never overflow `MaxEventBytes`.
- **Kafka headers:** Engine emits underscore keys (`event_id`, `correlation_id`,
  `causation_id`, `traceparent`, plus `failure_class` on DLQ) and accepts both
  underscore (`event_id`, `correlation_id`) and hyphen (`event-id`,
  `correlation-id`) headers on extraction.
- **Grader integrity:** Learner `source_files` containing test filenames
  (`*_test.go`, `test_*.py`, `*_test.py`, `*.test.js`, `*.spec.js`,
  `*.test.mjs`, `*.spec.mjs`), invalid UTF-8 paths, or empty `entry_package`
  segments (`a//b`) are rejected as `invalid_contract`.

## Source of truth and delivery

Kafka carries execution events. It is not the business source of truth. The
Engine owns execution processing and normalized outcomes; it does not own
learner identity, course or organization state, progress, billing, or other
business records. API remains the source of truth for those records.

Delivery is at-least-once. Result writers use `&kafkago.Hash{}` keyed by
`submission_id` with `RequiredAcks: RequireAll` and `MaxAttempts: 3`. Request
offsets advance strictly in contiguous per-partition watermark order and only
after durable result or quarantine publication succeeds. Consumers applying
results in the API must remain idempotent by `submission_id`/`execution_id`.

## Failure and offset policy

| Failure class | Processing disposition | Request offset |
| --- | --- | --- |
| `invalid_contract` | Publish original request and failure to `execution.dlq.v1` | Commit watermark after DLQ publish succeeds |
| `transient_platform` | Retry result publish with exponential backoff + jitter (without re-running sandbox), or retry record on fetch/run transient faults | Leave uncommitted while retrying |
| `learner` | Publish normalized failed result (`FAILED`, `COMPILE_ERROR`, `RUNTIME_ERROR`, `TIMEOUT`) to `execution.result.v1` | Commit watermark after result publish succeeds |
| `permanent_platform` | Publish to `execution.dlq.v1`; if decoded valid job (`submission_id` + `execution_id` known), ALSO publish terminal `SYSTEM_ERROR` result to `execution.result.v1` so submissions never stay stuck in `QUEUED` | Commit watermark after durable publication succeeds |

Transient broker errors including `RebalanceInProgress`, `IllegalGeneration`,
`UnknownMemberId`, `BrokerNotAvailable`, `NotLeaderForPartition`,
`GroupCoordinatorNotAvailable`, `NotCoordinatorForGroup`, `net.Error`,
`ECONNREFUSED`, `ECONNRESET`, `EPIPE`, `io.EOF`, and `io.ErrUnexpectedEOF` are
classified as `transient_platform`.

## Contract fixtures

Byte-for-byte canonical fixtures checked into `test/fixtures/contracts/`:

- `execution-requested-v1.json`
- `execution-result-v1.json`
- `execution-dlq-v1.json`

API and Engine keep independent identical copies so each repository builds and
tests without sibling checkouts.

## Security guarantees

Every runner (`gosandbox`, `pysandbox`, `nodesandbox`, `sqlsandbox`) enforces:

- Non-root UID/GID `65534` inside `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC | CLONE_NEWPID | CLONE_NEWNS` (fail-closed by default).
- Private mounts (`MS_REC | MS_PRIVATE`), private `/proc` when permitted, read-only workspace and cache bind mounts, zero capabilities, and `PR_SET_NO_NEW_PRIVS`.
- Atomic PID-namespace teardown terminating even `setsid()`-detached grandchildren on timeout or cancellation, plus optional cgroups v2 per-job sub-cgroups (`ENGINE_SANDBOX_CGROUP_ROOT`).
- Symlink-safe ephemeral workspaces cleaned up on every exit path, stripped environment (zero host secrets), direct argv execution (zero shell interpolation), two-phase Go test compilation + framed `-test.v=test2json -test.paniconexit0` anti-spoofing, `sqlite3 -safe` blocking `.shell`/file I/O, and `Total > 0` enforcement before `PASSED`.
