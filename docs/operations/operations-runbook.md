# Stack Atlas Engine Operations Runbook

This runbook covers host prerequisites, multi-runtime sandbox isolation, Kafka/Redpanda TLS/SASL and dead-letter triage, HTTP probes, Prometheus alerting thresholds, graceful shutdown draining, and incident recovery for `stack-atlas-engine`.

See [`.env.example`](../../.env.example) for the complete list of `ENGINE_*` configuration variables and [`docs/execution-contract-boundary.md`](../execution-contract-boundary.md) for contract ownership and delivery guarantees.

---

## 1. Linux Namespace & Cgroups v2 Isolation Prerequisites

`internal/runner/registry` dispatches untrusted learner workloads across four hardened runtimes (`go`, `python`, `javascript`, `sql`) sharing `internal/runner/isolation`.

### Kernel & Sysctl Requirements

At startup and on `/readyz`, `isolation.ProbeNamespaceSupport()` spawns a self-probe child process with:

- `CLONE_NEWUSER | CLONE_NEWNET | CLONE_NEWIPC | CLONE_NEWPID | CLONE_NEWNS`
- `Setpgid: true`
- Single-ID `uid_map` / `gid_map` mapping container UID/GID `65534` (`nobody`) to the worker's host UID/GID (`GidMappingsEnableSetgroups: false`)
- Private mounts (`MS_REC | MS_PRIVATE`), private `/proc` mount (when allowed by container LSM), read-only bind mounts for workspace/cache directories, complete capability drop, and `PR_SET_NO_NEW_PRIVS`

Host Linux kernels must allow unprivileged user namespaces:

```bash
sysctl kernel.unprivileged_userns_clone
```

If set to `0`, enable it persistently:

```bash
sudo sysctl -w kernel.unprivileged_userns_clone=1
echo 'kernel.unprivileged_userns_clone=1' | sudo tee /etc/sysctl.d/99-stack-atlas-userns.conf
```

### Optional Cgroups v2 Per-Job Enforcement (`ENGINE_SANDBOX_CGROUP_ROOT`)

When a writable delegated cgroups v2 directory is configured via `ENGINE_SANDBOX_CGROUP_ROOT`, `isolation.PrepareJobCgroup` creates a per-job sub-cgroup enforcing `memory.max`, `memory.swap.max=0`, `pids.max`, and `cpu.max`, places the sandbox child atomically via `CLONE_INTO_CGROUP` (`UseCgroupFD`), and triggers `cgroup.kill` on timeout/cleanup.

### Fail-Closed Policy (`ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false`)

- **Production Default:** `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=false` (fail-closed).
- If namespace probing fails while fallback is disabled, `/readyz` returns `503 Service Unavailable`, and any job execution fails with `permanent_platform` (publishing both an `execution.dlq.v1` record and a terminal `SYSTEM_ERROR` `execution.result.v1` event so submissions never hang in `QUEUED`).
- Never enable `ENGINE_SANDBOX_ALLOW_HOST_FALLBACK=true` in production.

### Container Runtime Configuration

The production `Dockerfile` builds a non-root (`USER 10001:10001`) image running under `tini` with Go `1.27.5`, `python3`, `nodejs`, and `sqlite`:

- `ENGINE_METRICS_ADDR=:18081` (`EXPOSE 18081`, `HEALTHCHECK` on `http://127.0.0.1:18081/healthz`)
- `ENGINE_SHUTDOWN_TIMEOUT=35s`
- `ENGINE_MAX_CONCURRENT_JOBS=4`
- `ENGINE_SANDBOX_STDLIB_CACHE_DIR=/opt/stack-atlas/go-stdlib-cache` (immutable read-only Go stdlib cache seeded via fast overlay)
- `TMPDIR=/tmp/stack-atlas-sandbox`

Deploy with the custom least-privilege seccomp profile permitting user/net/ipc/pid/mount namespaces while dropping all container capabilities (`cap_drop: [ALL]`) and never running `privileged: true` or mounting Docker sockets.

---

## 2. Kafka / Redpanda Topics, Concurrency, TLS/SASL & DLQ Replay

### Configured Topics & Consumer Semantics

| Env Variable | Default / Canonical Value | Purpose |
| --- | --- | --- |
| `ENGINE_KAFKA_BROKERS` | *(unset = idle mode)* | Comma-separated Kafka/Redpanda bootstrap addresses |
| `ENGINE_KAFKA_GROUP_ID` | `stack-atlas-engine-workers` | Consumer group ID for request intake |
| `ENGINE_KAFKA_REQUEST_TOPIC` | `execution.requested.v1` | Inbound execution requests (`producer: stack-atlas-api`) |
| `ENGINE_KAFKA_RESULT_TOPIC` | `execution.result.v1` | Outbound execution results (`producer: stack-atlas-engine`, `Hash` keyed by `submission_id`) |
| `ENGINE_KAFKA_QUARANTINE_TOPIC` | `execution.dlq.v1` | Dead-letter quarantine records (`producer: stack-atlas-engine`) |
| `ENGINE_KAFKA_RETRY_BACKOFF` | `250ms` | Base backoff for transient broker retries |
| `ENGINE_MAX_CONCURRENT_JOBS` | `4` | Bounded concurrent execution worker pool size |
| `ENGINE_KAFKA_TLS_ENABLED` | `false` | Enable TLS 1.2+ (`ENGINE_KAFKA_TLS_CA_FILE`, `ENGINE_KAFKA_TLS_INSECURE_SKIP_VERIFY`) |
| `ENGINE_KAFKA_SASL_MECHANISM` | *(unset)* | Optional `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512` (`ENGINE_KAFKA_SASL_USERNAME`, `ENGINE_KAFKA_SASL_PASSWORD`) |

- **Concurrent pool with ordered watermark commits:** Up to `ENGINE_MAX_CONCURRENT_JOBS` jobs run concurrently across goroutines while `partitionWatermarkTracker` serializes commits per partition so offsets NEVER commit out of order.
- **Separated publish retries:** Transient result publication failures retry with exponential backoff + jitter without re-executing the sandbox.
- **Permanent platform failures:** For decoded valid jobs (`submission_id` + `execution_id` known), Engine publishes BOTH an `execution.dlq.v1` record and a terminal `SYSTEM_ERROR` `execution.result.v1` record before committing the offset watermark.
- **Transient error recovery:** `RebalanceInProgress`, `IllegalGeneration`, `UnknownMemberId`, `BrokerNotAvailable`, `NotLeaderForPartition`, `GroupCoordinatorNotAvailable`, `net.Error`, `ECONNREFUSED`, `ECONNRESET`, `EPIPE`, `io.EOF`, and `io.ErrUnexpectedEOF` retry cleanly (`MaxAttempts: 3`).

### DLQ Triage & Replay Workflow

1. Inspect recent DLQ records:

   ```bash
   rpk topic consume execution.dlq.v1 --brokers "$ENGINE_KAFKA_BROKERS" --offset -10 --num 10
   ```

2. Check `failure_class`, `failure_reason`, `extracted`, and `original_value_truncated`:

   ```bash
   jq '{failure_class, failure_reason, source, extracted, original_value_bytes, original_value_truncated}' dlq-event.json
   jq -r '.original_value_base64' dlq-event.json | base64 -d | jq .
   ```

3. Never replay records where `original_value_truncated` is `true` directly from DLQ; re-trigger those from the API outbox/database.

---

## 3. Health Probes and Prometheus Alert Thresholds

When `ENGINE_METRICS_ADDR` is configured (`:18081` in `Dockerfile`), `observability.Server` exposes:

| Endpoint | Methods | Status & Response | Intended Use |
| --- | --- | --- | --- |
| `GET /healthz` | `GET`, `HEAD` | `200 OK` `{"status":"ok"}` | Container `HEALTHCHECK` & Kubernetes `livenessProbe` |
| `GET /readyz` | `GET`, `HEAD` | `200 OK` when ready AND all live checks (`sandbox`, `stdlib_cache`, `kafka`) pass; `503 Service Unavailable` with check diagnostics otherwise | Kubernetes `readinessProbe` |
| `GET /metrics` | `GET`, `HEAD` | `200 OK` (`text/plain; version=0.0.4; charset=utf-8`) | Prometheus scrape target |

### Exported Metrics (`GET /metrics`)

- `engine_executions_total{outcome="..."}` (counter)
- `engine_execution_duration_seconds` (histogram)
- `engine_execution_timeouts_total` (counter)
- `engine_publish_failures_total` (counter)
- `engine_cleanup_failures_total` (counter)
- `engine_dlq_published_total{failure_class="..."}` (counter)
- `engine_active_jobs` (gauge, bounded by `ENGINE_MAX_CONCURRENT_JOBS`)
- `engine_sandbox_startup_seconds` (histogram)
- `engine_queue_wait_seconds` (histogram)

### Recommended Alert Thresholds

| Metric | Condition | Severity | Action |
| --- | --- | --- | --- |
| `engine_publish_failures_total` | `increase(engine_publish_failures_total[5m]) > 0` / `rate(...[5m]) > 0.1` | Warning / Critical | Check Kafka/Redpanda broker reachability, TLS/SASL credentials, ACLs, and topic health. |
| `engine_dlq_published_total` | `increase(engine_dlq_published_total{failure_class="permanent_platform"}[5m]) > 0` | Critical | Inspect DLQ `failure_reason` and `/readyz` checks; likely sandbox kernel/seccomp or toolchain issue. |
| `engine_cleanup_failures_total` | `increase(engine_cleanup_failures_total[10m]) > 0` | Warning / Page | Check `/tmp/stack-atlas-sandbox` permissions, mounts, and disk/inode pressure. |
| `engine_queue_wait_seconds` | `histogram_quantile(0.95, sum by (le) (rate(engine_queue_wait_seconds_bucket[10m]))) > 5` | Warning | Scale Engine replicas (KEDA Kafka lag) or review `ENGINE_MAX_CONCURRENT_JOBS`. |
| `engine_active_jobs` | `engine_active_jobs > ENGINE_MAX_CONCURRENT_JOBS` or stuck flat with growing lag | Critical | Check worker logs and thread/goroutine state; roll pod if wedged. |

---

## 4. Graceful Drain (`ENGINE_SHUTDOWN_TIMEOUT`) and Exit Codes

1. `SIGINT` / `SIGTERM` flips `/readyz` to `503` and stops Kafka intake immediately.
2. Active jobs drain within the job-cancel window (`30s` under the `35s` default).
3. If jobs remain at deadline, contexts cancel (`SIGKILL` to PID namespace / cgroup v2 `cgroup.kill`), and the worker enters the separate `5s` cleanup grace window to remove ephemeral workspaces and close Kafka connections cleanly.
4. Set Kubernetes `terminationGracePeriodSeconds >= ENGINE_SHUTDOWN_TIMEOUT + 15s` (e.g. `50s` for `35s`).
5. **Process Exit Codes:**
   - `0`: clean shutdown on `SIGINT`/`SIGTERM`
   - `1`: fatal runtime worker loop error
   - `2`: invalid configuration or composition failure at startup
