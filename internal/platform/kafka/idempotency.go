package kafka

import (
	"fmt"
	"sync"
	"time"
)

// AcquireStatus reports whether a submission can proceed, is currently in
// flight, or was already published recently by this worker process.
type AcquireStatus int

const (
	AcquireProceed AcquireStatus = iota
	AcquireInFlight
	AcquireCompleted
)

type completedEntry struct {
	id        string
	expiresAt time.Time
	seq       uint64
}

// IdempotencyOption configures optional behavior on IdempotencyGuard.
type IdempotencyOption func(*IdempotencyGuard)

// WithIdempotencyClock overrides the clock used for TTL expiration in tests.
func WithIdempotencyClock(now func() time.Time) IdempotencyOption {
	return func(g *IdempotencyGuard) {
		if now != nil {
			g.now = now
		}
	}
}

// IdempotencyGuard provides bounded, thread-safe, in-memory deduplication by
// submission_id for in-flight and recently-completed executions.
type IdempotencyGuard struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	seq        uint64
	inFlight   map[string]struct{}
	completed  map[string]completedEntry
	order      []completedEntry
}

// NewIdempotencyGuard creates a bounded idempotency guard with positive capacity and TTL.
func NewIdempotencyGuard(maxEntries int, ttl time.Duration, opts ...IdempotencyOption) (*IdempotencyGuard, error) {
	if maxEntries <= 0 {
		return nil, fmt.Errorf("idempotency maxEntries must be positive")
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("idempotency ttl must be positive")
	}
	g := &IdempotencyGuard{
		maxEntries: maxEntries,
		ttl:        ttl,
		now:        time.Now,
		inFlight:   make(map[string]struct{}),
		completed:  make(map[string]completedEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	return g, nil
}

// Acquire checks whether submissionID is already in flight or recently completed.
// When returning AcquireProceed, the caller owns the in-flight slot and must
// call either Complete or Release.
func (g *IdempotencyGuard) Acquire(submissionID string) AcquireStatus {
	if submissionID == "" {
		return AcquireProceed
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.now()
	g.pruneExpiredLocked(now)

	if _, active := g.inFlight[submissionID]; active {
		return AcquireInFlight
	}
	if entry, done := g.completed[submissionID]; done {
		if now.Before(entry.expiresAt) {
			return AcquireCompleted
		}
		delete(g.completed, submissionID)
	}

	g.inFlight[submissionID] = struct{}{}
	return AcquireProceed
}

// Complete marks submissionID as recently completed after result publication
// succeeds, releasing its in-flight slot and enforcing bounded capacity.
func (g *IdempotencyGuard) Complete(submissionID string) {
	if submissionID == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	delete(g.inFlight, submissionID)
	now := g.now()
	g.pruneExpiredLocked(now)

	if _, exists := g.completed[submissionID]; !exists {
		for len(g.completed) >= g.maxEntries && len(g.order) > 0 {
			oldest := g.order[0]
			g.order = g.order[1:]
			if cur, ok := g.completed[oldest.id]; ok && cur.seq == oldest.seq {
				delete(g.completed, oldest.id)
			}
		}
	}

	g.seq++
	entry := completedEntry{
		id:        submissionID,
		expiresAt: now.Add(g.ttl),
		seq:       g.seq,
	}
	g.completed[submissionID] = entry
	g.order = append(g.order, entry)
	if len(g.order) > g.maxEntries*2 {
		g.compactOrderLocked()
	}
}

// Release frees the in-flight slot without marking submissionID completed so a
// transient failure can be retried safely.
func (g *IdempotencyGuard) Release(submissionID string) {
	if submissionID == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.inFlight, submissionID)
}

func (g *IdempotencyGuard) pruneExpiredLocked(now time.Time) {
	for len(g.order) > 0 {
		head := g.order[0]
		if now.Before(head.expiresAt) {
			break
		}
		g.order = g.order[1:]
		if cur, ok := g.completed[head.id]; ok && cur.seq == head.seq {
			delete(g.completed, head.id)
		}
	}
}

func (g *IdempotencyGuard) compactOrderLocked() {
	compacted := make([]completedEntry, 0, len(g.completed))
	for _, entry := range g.order {
		if cur, ok := g.completed[entry.id]; ok && cur.seq == entry.seq {
			compacted = append(compacted, entry)
		}
	}
	g.order = compacted
}
