// Package observability provides Prometheus-formatted execution metrics and
// HTTP liveness, readiness, and metrics endpoints for the Engine worker.
package observability

import (
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	executionDurationBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	sandboxStartupBuckets    = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	queueWaitBuckets         = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
)

type histogram struct {
	mu      sync.Mutex
	bounds  []float64
	buckets []uint64
	count   uint64
	sum     float64
}

func newHistogram(bounds []float64) *histogram {
	return &histogram{
		bounds:  bounds,
		buckets: make([]uint64, len(bounds)),
	}
}

func (h *histogram) observe(seconds float64) {
	if seconds < 0 {
		seconds = 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, bound := range h.bounds {
		if seconds <= bound {
			h.buckets[i]++
		}
	}
	h.count++
	h.sum += seconds
}

func (h *histogram) appendPrometheus(b *strings.Builder, name, help string) {
	h.mu.Lock()
	buckets := append([]uint64(nil), h.buckets...)
	count := h.count
	sum := h.sum
	h.mu.Unlock()

	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(help)
	b.WriteByte('\n')

	b.WriteString("# TYPE ")
	b.WriteString(name)
	b.WriteString(" histogram\n")

	for i, bound := range h.bounds {
		b.WriteString(name)
		b.WriteString("_bucket{le=\"")
		b.WriteString(strconv.FormatFloat(bound, 'g', -1, 64))
		b.WriteString("\"} ")
		b.WriteString(strconv.FormatUint(buckets[i], 10))
		b.WriteByte('\n')
	}
	b.WriteString(name)
	b.WriteString("_bucket{le=\"+Inf\"} ")
	b.WriteString(strconv.FormatUint(count, 10))
	b.WriteByte('\n')

	b.WriteString(name)
	b.WriteString("_sum ")
	b.WriteString(strconv.FormatFloat(sum, 'g', -1, 64))
	b.WriteByte('\n')

	b.WriteString(name)
	b.WriteString("_count ")
	b.WriteString(strconv.FormatUint(count, 10))
	b.WriteByte('\n')
}

// Metrics records worker execution, timeout, publish, DLQ, cleanup, queue wait,
// and active job metrics.
type Metrics struct {
	activeJobs      atomic.Int64
	timeoutsTotal   atomic.Uint64
	publishFailures atomic.Uint64
	cleanupFailures atomic.Uint64

	outcomesMu sync.Mutex
	outcomes   map[string]uint64

	dlqMu        sync.Mutex
	dlqPublished map[string]uint64

	execDuration   *histogram
	sandboxStartup *histogram
	queueWait      *histogram
}

// NewMetrics constructs an initialized Metrics collector.
func NewMetrics() *Metrics {
	return &Metrics{
		outcomes:       make(map[string]uint64),
		dlqPublished:   make(map[string]uint64),
		execDuration:   newHistogram(executionDurationBuckets),
		sandboxStartup: newHistogram(sandboxStartupBuckets),
		queueWait:      newHistogram(queueWaitBuckets),
	}
}

// IncActiveJobs increments the currently active job gauge.
func (m *Metrics) IncActiveJobs() {
	if m == nil {
		return
	}
	m.activeJobs.Add(1)
}

// DecActiveJobs decrements the currently active job gauge.
func (m *Metrics) DecActiveJobs() {
	if m == nil {
		return
	}
	m.activeJobs.Add(-1)
}

// RecordExecution records a completed execution outcome and its duration.
func (m *Metrics) RecordExecution(outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	normalized := strings.TrimSpace(outcome)
	if normalized == "" {
		normalized = "UNKNOWN"
	}
	m.outcomesMu.Lock()
	m.outcomes[normalized]++
	m.outcomesMu.Unlock()

	if strings.EqualFold(normalized, "TIMEOUT") {
		m.timeoutsTotal.Add(1)
	}
	m.execDuration.observe(duration.Seconds())
}

// ObserveSandboxStartup records the duration required to prepare and launch a sandbox.
func (m *Metrics) ObserveSandboxStartup(duration time.Duration) {
	if m == nil {
		return
	}
	m.sandboxStartup.observe(duration.Seconds())
}

// ObserveQueueWait records the queue-to-start wait duration for an execution request.
func (m *Metrics) ObserveQueueWait(duration time.Duration) {
	if m == nil {
		return
	}
	m.queueWait.observe(duration.Seconds())
}

// IncDLQPublished increments the DLQ publication counter partitioned by failure_class.
func (m *Metrics) IncDLQPublished(failureClass string) {
	if m == nil {
		return
	}
	normalized := strings.TrimSpace(failureClass)
	if normalized == "" {
		normalized = "unknown"
	}
	m.dlqMu.Lock()
	m.dlqPublished[normalized]++
	m.dlqMu.Unlock()
}

// IncPublishFailures increments the Kafka publish failure counter.
func (m *Metrics) IncPublishFailures() {
	if m == nil {
		return
	}
	m.publishFailures.Add(1)
}

// IncCleanupFailures increments the sandbox workspace cleanup failure counter.
func (m *Metrics) IncCleanupFailures() {
	if m == nil {
		return
	}
	m.cleanupFailures.Add(1)
}

// FormatPrometheus renders all registered metrics in Prometheus text exposition format.
func (m *Metrics) FormatPrometheus() string {
	if m == nil {
		return ""
	}

	m.outcomesMu.Lock()
	keys := make([]string, 0, len(m.outcomes))
	snapshot := make(map[string]uint64, len(m.outcomes))
	for k, v := range m.outcomes {
		keys = append(keys, k)
		snapshot[k] = v
	}
	m.outcomesMu.Unlock()
	sort.Strings(keys)

	m.dlqMu.Lock()
	dlqKeys := make([]string, 0, len(m.dlqPublished))
	dlqSnapshot := make(map[string]uint64, len(m.dlqPublished))
	for k, v := range m.dlqPublished {
		dlqKeys = append(dlqKeys, k)
		dlqSnapshot[k] = v
	}
	m.dlqMu.Unlock()
	sort.Strings(dlqKeys)

	var b strings.Builder
	b.WriteString("# HELP engine_executions_total Total executions completed partitioned by outcome.\n")
	b.WriteString("# TYPE engine_executions_total counter\n")
	for _, outcome := range keys {
		b.WriteString("engine_executions_total{outcome=")
		b.WriteString(strconv.Quote(outcome))
		b.WriteString("} ")
		b.WriteString(strconv.FormatUint(snapshot[outcome], 10))
		b.WriteByte('\n')
	}

	m.execDuration.appendPrometheus(
		&b,
		"engine_execution_duration_seconds",
		"Execution duration distribution in seconds.",
	)

	appendCounter(&b, "engine_execution_timeouts_total", "Total executions that exceeded their wall-clock timeout.", m.timeoutsTotal.Load())
	appendCounter(&b, "engine_publish_failures_total", "Total result or quarantine publish failures.", m.publishFailures.Load())
	appendCounter(&b, "engine_cleanup_failures_total", "Total sandbox workspace cleanup failures.", m.cleanupFailures.Load())

	b.WriteString("# HELP engine_dlq_published_total Total quarantine/DLQ records published partitioned by failure_class.\n")
	b.WriteString("# TYPE engine_dlq_published_total counter\n")
	for _, class := range dlqKeys {
		b.WriteString("engine_dlq_published_total{failure_class=")
		b.WriteString(strconv.Quote(class))
		b.WriteString("} ")
		b.WriteString(strconv.FormatUint(dlqSnapshot[class], 10))
		b.WriteByte('\n')
	}

	b.WriteString("# HELP engine_active_jobs Current number of in-flight execution jobs.\n")
	b.WriteString("# TYPE engine_active_jobs gauge\n")
	b.WriteString("engine_active_jobs ")
	b.WriteString(strconv.FormatInt(m.activeJobs.Load(), 10))
	b.WriteByte('\n')

	m.sandboxStartup.appendPrometheus(
		&b,
		"engine_sandbox_startup_seconds",
		"Sandbox workspace setup and launch duration in seconds.",
	)
	m.queueWait.appendPrometheus(
		&b,
		"engine_queue_wait_seconds",
		"Queue-to-start wait duration for execution requests in seconds.",
	)
	return b.String()
}

// WritePrometheus writes all registered metrics in Prometheus text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	if m == nil || w == nil {
		return
	}
	_, _ = w.Write([]byte(m.FormatPrometheus()))
}

func appendCounter(b *strings.Builder, name, help string, val uint64) {
	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(help)
	b.WriteByte('\n')
	b.WriteString("# TYPE ")
	b.WriteString(name)
	b.WriteString(" counter\n")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(strconv.FormatUint(val, 10))
	b.WriteByte('\n')
}
