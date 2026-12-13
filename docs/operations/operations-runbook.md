# Stack Atlas Engine Operations Runbook

This runbook covers host prerequisites, Kafka/Redpanda dead-letter triage, HTTP probes, Prometheus alerting thresholds, graceful shutdown draining, and incident recovery for `stack-atlas-engine`.

See [`.env.example`](../../.env.example) for the complete list of `ENGINE_*` configuration variables and [`docs/execution-contract-boundary.md`](../execution-contract-boundary.md) for contract ownership and delivery guarantees.

---

## 1. Linux Namespace Isolation Prerequisites

`internal/runner/gosandbox` executes untrusted Go learner submissions (`go test -json -vet=off -count=1`) inside ephemeral per-job workspaces using Linux namespaces and resource limits.

### Kernel & Sysctl Requirements

At runtime, `gosandbox.ProbeNamespaceSupport()` spawns a self-probe child process with:

- `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC`
- `Setpgid: true`
- Single-ID `uid_map` / `gid_map` mapping container UID/GID `65534` (`nobody`) to the worker's host UID/GID, with `GidMappingsEnableSetgroups: false`

Host Linux kernels must allow unprivileged user namespaces:

```bash
# Verify unprivileged user namespaces are enabled (expected: 1)
sysctl kernel.unprivileged_userns_clone
```

If set to `0`, enable it persistently:

```bash
sudo sysctl -w kernel.unprivileged_userns_clone=1
echo 'kernel.unprivileged_userns_clone=1' | sudo tee /etc/sysctl.d/99-stack-atlas-userns.conf
```

On Ubuntu 24.04+ hosts with AppArmor userns restrictions (`kernel.apparmor_restrict_unprivileged_userns=1`), either grant an AppArmor profile permitting `userns` for the worker runtime/container or configure the host policy according to your cluster security standard so `ProbeNamespaceSupport()` does not fail with `EPERM`/`EACCES`.

### Fail-Closed Policy (`ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false`)

- **Default & Production Policy:** `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false` (fail-closed).
- When `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false` and the namespace probe fails (`EPERM`, `EACCES`, or `ENOSYS`), `gosandbox.Runner.Run` refuses to execute learner code and returns a `permanent_platform` error (`sandbox namespace isolation unavailable and host fallback disabled`).
- Those jobs are routed to `execution.dlq.v1` rather than executing without network/user/IPC namespace isolation.
- **Fallback Warning:** Setting `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=true` is strictly for constrained local development or CI environments where the kernel blocks unprivileged userns. When fallback is active, the worker logs a single startup warning and runs with process-group (`Setpgid`) and `RLIMIT_*` bounds only—**network isolation is not active**. Never enable host fallback in production.

### Container Seccomp, Userns, and Runtime Constraints

The production `Dockerfile` builds a non-root runtime image (`USER 10001:10001`, UID/GID `10001`) with:

- `ENGINE_METRICS_ADDR=:9090`
- `ENGINE_SANDBOX_STDLIB_CACHE_DIR=/opt/stack-atlas/go-stdlib-cache` (read-only pre-warmed stdlib `GOCACHE`)
- `TMPDIR=/tmp/stack-atlas-sandbox`

When deploying to Docker, containerd, or Kubernetes:

1. **Seccomp / AppArmor:** The container runtime's seccomp/AppArmor profile must permit `clone` with `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC` (and writing `/proc/self/uid_map`, `/proc/self/gid_map`, `/proc/self/setgroups`) from UID `10001` inside the container. If the container runtime blocks nested user namespaces, use a dedicated seccomp profile allowing `unshare`/`clone` userns flags or Kubernetes user-namespace support (`hostUsers: false` where supported) rather than escalating privileges.
2. **Never run privileged:** Do **not** set `privileged: true`, grant `CAP_SYS_ADMIN`, mount `/var/run/docker.sock`, or mount host filesystems into the worker container.
3. **Writable scratch space:** Ensure `/tmp/stack-atlas-sandbox` (or `TMPDIR`) is writable by UID `10001` with sufficient ephemeral storage and inodes for concurrent workspace copies and compiled test binaries. If mounting `/tmp` as `tmpfs` or `emptyDir`, ensure `exec` is permitted (`noexec` will block compiled `go test` binaries) and size it for workspace + stdlib cache copies.
4. **Per-job OS limits:** Every execution enforces `RLIMIT_AS` (`limits.memory_mb + 1536 MiB`), `RLIMIT_CPU`, `RLIMIT_FSIZE` (`64 MiB`), `RLIMIT_NPROC`, `GOMEMLIMIT`, `GOMAXPROCS`, `GOPROXY=off`, `GOSUMDB=off`, `CGO_ENABLED=0`, and `limits.max_output_bytes`.

---

## 2. Kafka / Redpanda Topics and DLQ Triage & Replay

### Configured Topics & Consumer Semantics

| Env Variable | Default / Canonical Topic | Purpose |
| --- | --- | --- |
| `ENGINE_KAFKA_BROKERS` | *(unset = idle mode)* | Comma-separated Kafka/Redpanda bootstrap addresses |
| `ENGINE_KAFKA_GROUP_ID` | `stack-atlas-engine-worker` | Consumer group ID for request intake |
| `ENGINE_KAFKA_REQUEST_TOPIC` | `execution.requested.v1` | Inbound execution requests (`producer: stack-atlas-api`) |
| `ENGINE_KAFKA_RESULT_TOPIC` | `execution.result.v1` | Outbound execution results (`producer: stack-atlas-engine`) |
| `ENGINE_KAFKA_QUARANTINE_TOPIC` | `execution.dlq.v1` | Dead-letter quarantine records (`producer: stack-atlas-engine`) |
| `ENGINE_KAFKA_RETRY_BACKOFF` | `250ms` | Backoff between transient retry attempts |

- **Sequential per-worker processing & at-least-once delivery:** `kafka.Transport` configures `QueueCapacity: 1`, `CommitInterval: 0`, and `RequiredAcks: RequireAll`. Each fetched request is decoded, executed, published to `execution.result.v1` or `execution.dlq.v1`, and **only then** committed on `execution.requested.v1`.
- **In-memory deduplication:** `kafka.IdempotencyGuard` caches `submission_id` values up to `ENGINE_IDEMPOTENCY_MAX_ENTRIES` (default `1024`) for `ENGINE_IDEMPOTENCY_TTL` (default `15m`). If a duplicate `submission_id` arrives within that window after completion, the worker commits the offset without re-running. Downstream API consumers must still be idempotent across worker restarts.
- **Failure policy:**
  - `invalid_contract`: Published to `execution.dlq.v1`, then request offset committed.
  - `permanent_platform`: Published to `execution.dlq.v1`, then request offset committed.
  - `learner`: Normalized as a completed result (`FAILED`, `COMPILE_ERROR`, `RUNTIME_ERROR`, or `TIMEOUT`) on `execution.result.v1`, then request offset committed.
  - `transient_platform`: Retried in place with `ENGINE_KAFKA_RETRY_BACKOFF` without committing the request offset.

### Quarantine Record Format (`execution.dlq.v1`)

`executionv1.Codec.EncodeInvalid` emits a JSON envelope with:

- `failure_class` (`invalid_contract` or `permanent_platform`; also copied to Kafka header `failure_class`)
- `failure_reason` (sanitized error string, capped at 1024 bytes)
- `source` (`topic`, `partition`, `offset`)
- `extracted` (`event_id`, `correlation_id`, `causation_id`, `traceparent`, `submission_id`, `execution_id` when extractable)
- `original_key_base64`
- `original_value_base64`, `original_value_bytes`, `original_value_truncated` (raw payloads larger than `700 KiB` are truncated to fit within the `1 MiB` event limit)
- `original_headers` (`key`, `value_base64`)

### DLQ Triage Workflow

1. **Inspect recent DLQ messages** using `rpk` (Redpanda) or `kcat`:

   ```bash
   rpk topic consume execution.dlq.v1 --brokers "$ENGINE_KAFKA_BROKERS" --offset -10 --num 10
   ```

2. **Classify the root cause** from `failure_class` and `failure_reason`:
   - `permanent_platform` with `"sandbox namespace isolation unavailable"`: Host kernel or container seccomp/AppArmor blocked `CLONE_NEWUSER`. Fix host/container isolation first before replaying.
   - `permanent_platform` with `"configured stdlib cache directory ... unavailable"` or `"start sandbox process"`: Check container image / `ENGINE_SANDBOX_STDLIB_CACHE_DIR` / `TMPDIR` disk space and permissions.
   - `invalid_contract`: API producer sent a malformed JSON envelope, wrong `schema_version`, unsupported `runtime`/`mode`, oversized file/event, or colliding `source_files`/`test_files` paths. Fix upstream producer or exercise definition; do not replay invalid payloads unmodified.

3. **Extract and inspect the original request payload:**

   ```bash
   # Save one DLQ JSON value to dlq-event.json, then inspect metadata and decode original payload
   jq '{failure_class, failure_reason, source, extracted, original_value_bytes, original_value_truncated}' dlq-event.json
   jq -r '.original_value_base64' dlq-event.json | base64 -d | jq .
   ```

### DLQ Replay Workflow

> [!IMPORTANT]
> Check `original_value_truncated` before replaying from a DLQ message. If `original_value_truncated` is `true` (original payload exceeded `700 KiB`), the DLQ payload is incomplete and **must** be re-triggered from the API outbox/database rather than replayed from `execution.dlq.v1`.

1. Confirm the underlying platform issue (`permanent_platform`) or upstream schema bug (`invalid_contract`) is resolved and workers are `/readyz` `200 OK`.
2. Ensure no duplicate submission state conflicts exist downstream (`submission_id` / `execution_id`). If replaying a `submission_id` within `ENGINE_IDEMPOTENCY_TTL` (`15m`) that was **not** marked completed (quarantined jobs do not call `Complete`), it will execute immediately; if previously completed, wait for TTL expiry or use a fresh `execution_id`/`submission_id` via API re-trigger.
3. For untruncated `permanent_platform` DLQ events, decode key and value and publish back to `execution.requested.v1`:

   ```bash
   KEY=$(jq -r '.original_key_base64 // ""' dlq-event.json | base64 -d)
   jq -r '.original_value_base64' dlq-event.json | base64 -d > request-replay.json

   # Produce back to execution.requested.v1 with the original submission key
   printf '%s\t' "$KEY" | cat - request-replay.json | \
     rpk topic produce execution.requested.v1 --brokers "$ENGINE_KAFKA_BROKERS" -f '%k\t%v'
   ```

4. Verify a corresponding record appears on `execution.result.v1` with matching `correlation_id` and `submission_id`, and confirm `execution.dlq.v1` does not increment again.

---

## 3. Health Probes and Prometheus Alert Thresholds

When `ENGINE_METRICS_ADDR` is configured (default `:9090` in `Dockerfile`), `observability.Server` exposes:

| Endpoint | Methods | Status & Response | Intended Use |
| --- | --- | --- | --- |
| `GET /healthz` | `GET`, `HEAD` | `200 OK` `{"status":"ok"}` | Container `HEALTHCHECK` & Kubernetes `livenessProbe` |
| `GET /readyz` | `GET`, `HEAD` | `200 OK` `{"status":"ready"}` when accepting work; `503 Service Unavailable` `{"status":"not_ready"}` before startup or during shutdown/loop exit | Kubernetes `readinessProbe` |
| `GET /metrics` | `GET`, `HEAD` | `200 OK` (`text/plain; version=0.0.4; charset=utf-8`) | Prometheus scrape target |

### Exported Metrics (`GET /metrics`)

- `engine_executions_total{outcome="..."}` (counter): Total completed executions partitioned by outcome (`PASSED`, `FAILED`, `COMPILE_ERROR`, `RUNTIME_ERROR`, `TIMEOUT`, `SYSTEM_ERROR`, or failure class).
- `engine_execution_duration_seconds` (histogram): Execution duration distribution (`le`: `0.05`, `0.1`, `0.25`, `0.5`, `1`, `2.5`, `5`, `10`, `30`, `+Inf`).
- `engine_execution_timeouts_total` (counter): Total executions that exceeded their wall-clock timeout.
- `engine_publish_failures_total` (counter): Total `execution.result.v1` or `execution.dlq.v1` publish failures.
- `engine_cleanup_failures_total` (counter): Total sandbox workspace cleanup (`os.RemoveAll`) failures.
- `engine_active_jobs` (gauge): Current number of in-flight execution jobs per worker process.
- `engine_sandbox_startup_seconds` (histogram): Sandbox workspace setup and launch duration (`le`: `0.01`, `0.05`, `0.1`, `0.25`, `0.5`, `1`, `2.5`, `5`, `+Inf`).

### Recommended Alert Thresholds

| Metric | Condition | Severity | Meaning & Action |
| --- | --- | --- | --- |
| `engine_publish_failures_total` | `increase(engine_publish_failures_total[5m]) > 0` (warning) / `rate(engine_publish_failures_total[5m]) > 0.1` for 5m (critical) | Warning / Critical | Worker cannot publish results or quarantine events to Kafka/Redpanda; offsets remain uncommitted and partition lag will grow. Check broker health, ACLs, network connectivity, and message size limits. |
| `engine_cleanup_failures_total` | `increase(engine_cleanup_failures_total[10m]) > 0` | Warning / Page | Ephemeral sandbox directory deletion failed (`os.RemoveAll`). Risk of `/tmp/stack-atlas-sandbox` disk or inode exhaustion. Inspect worker logs (`sandbox workspace cleanup failed`) and host filesystem permissions/mounts. |
| `engine_execution_timeouts_total` | `rate(engine_execution_timeouts_total[15m]) / clamp_min(sum(rate(engine_executions_total[15m])), 1e-6) > 0.15` for 10m (or `increase(...[5m]) > 10`) | Warning | High rate of jobs hitting wall-clock `timeout_ms`. Could indicate abusive infinite-loop submissions, host CPU throttling/noisy neighbors, or missing pre-warmed stdlib cache causing compilation slowdowns. |
| `engine_active_jobs` | `engine_active_jobs > 1` on a single instance (anomaly) OR `engine_active_jobs == 1` with `increase(engine_executions_total[5m]) == 0` while consumer lag > 0 | Critical | Normal sequential intake keeps `engine_active_jobs` at `0` or `1`. Stuck at `1` beyond `MaxTimeoutMS` (`30s`) indicates a hung subprocess or process-group termination failure; capture stack dump / restart pod. |
| `engine_execution_duration_seconds` | `histogram_quantile(0.95, sum by (le) (rate(engine_execution_duration_seconds_bucket[10m]))) > 10` for 10m | Warning | p95 execution latency approaching upper bounds (`MaxTimeoutMS` = `30s`). Correlate with `engine_sandbox_startup_seconds` to determine whether slowdown is workspace/cache setup vs. `go test` runtime or CPU starvation. |

---

## 4. Graceful Drain (`ENGINE_SHUTDOWN_TIMEOUT`) and Incident Recovery

### Shutdown & Drain Sequence

`cmd/worker` catches `SIGINT` and `SIGTERM` via `signal.NotifyContext`:

1. **Readiness flips immediately:** `Worker.Run` calls `obsServer.SetReady(false)` so `/readyz` returns `503`.
2. **Intake stops cleanly:** `kafka.Transport.Run` stops fetching new records from `execution.requested.v1`.
3. **In-flight job drain:** Any currently executing record continues under a detached drain context bounded by `ENGINE_SHUTDOWN_TIMEOUT` (default `10s`). This allows the active `go test` job, result/quarantine publish, and offset commit to complete cleanly.
4. **Timeout enforcement:** If the in-flight record does not finish before `ENGINE_SHUTDOWN_TIMEOUT` expires:
   - Worker logs `worker shutdown drain timeout exceeded`.
   - The drain context is canceled (`context.DeadlineExceeded`), triggering `killProcessGroup` (`SIGKILL` to `-pgid`) on any running sandbox process group and running `defer ws.cleanup()`.
   - `Transport.Close()` closes the Kafka reader, result writer, quarantine writer, and idle connections, allowing up to a `100ms` grace window.
5. **Cleanup & observability exit:** `sandbox.Close()` deletes any runner-owned temporary stdlib cache directory, and `obsServer` shuts down within a bounded `2s` wait.

**Orchestrator Configuration Rule:** Set `terminationGracePeriodSeconds` (Kubernetes) or `stop_grace_period` (Docker Compose) to at least `ENGINE_SHUTDOWN_TIMEOUT + 10s` (for example, `ENGINE_SHUTDOWN_TIMEOUT=15s` with `terminationGracePeriodSeconds: 30`) so the orchestrator never sends `SIGKILL` before the worker completes its own drain and sandbox cleanup.

### Incident Recovery Playbooks

#### A. Worker Crash-Looping on Startup (`exit 2`)

- **Check logs:** `cmd/worker` exits with code `2` on invalid `ENGINE_*` configuration (`worker configuration: ...`) or invalid Kafka wiring (`worker composition: ...`).
- **Common cause:** `ENGINE_KAFKA_BROKERS` is set, while one of `ENGINE_KAFKA_GROUP_ID`, `ENGINE_KAFKA_REQUEST_TOPIC`, `ENGINE_KAFKA_RESULT_TOPIC`, or `ENGINE_KAFKA_QUARANTINE_TOPIC` is missing/blank, or `ENGINE_METRICS_ADDR` has an invalid `host:port`.
- **Recovery:** Compare environment variables against [`.env.example`](../../.env.example).

#### B. Consumer Lag Growing / Partition Stalled

- **Check:** Verify `/readyz` is `200`, inspect `engine_publish_failures_total`, `engine_active_jobs`, and structured JSON logs on stdout.
- **Cause:** Because `Transport.Run` commits sequentially and retries `transient_platform` errors (broker unreachable, timeouts, temporary errors) without advancing offsets, a broker outage or unreachable result/DLQ topic pauses partition consumption safely without dropping jobs.
- **Recovery:** Restore Kafka/Redpanda reachability; the worker automatically resumes from the uncommitted offset via `ENGINE_KAFKA_RETRY_BACKOFF`. If `engine_active_jobs == 1` with no progress for > 1 minute, `SIGTERM` the affected worker instance so it drains/kills the child process group and restarts cleanly.

#### C. Disk Pressure Under `TMPDIR` (`/tmp/stack-atlas-sandbox`)

- **Check:** Monitor `engine_cleanup_failures_total` and available space/inodes on `/tmp/stack-atlas-sandbox`.
- **Cause:** Hard `SIGKILL` of the worker container (bypassing `SIGTERM` drain) or permission errors during `os.RemoveAll` can leave behind `stack-atlas-job-*` or `stack-atlas-stdlib-*` directories.
- **Recovery:**
  1. Ensure orchestrator grace period exceeds `ENGINE_SHUTDOWN_TIMEOUT`.
  2. Safely drain and restart the pod/container (ephemeral container `/tmp/stack-atlas-sandbox` is reset on container recreation), or on persistent volumes remove stale directories older than the maximum execution timeout (`30s`) while no job owns them.

#### D. Duplicate Result Delivery After Unclean Restart

- **Behavior:** If a worker publishes to `execution.result.v1` and crashes or hits `ENGINE_SHUTDOWN_TIMEOUT` before `CommitMessages` succeeds, Kafka redelivers the uncommitted request to the consumer group on restart. Because `IdempotencyGuard` is in-memory, a restarted worker will re-execute the request and emit a second `execution.result.v1` event.
- **Recovery:** No manual intervention is required on Engine; downstream API consumers apply results idempotently by `submission_id` / `execution_id`.
