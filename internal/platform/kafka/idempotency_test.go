package kafka

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewIdempotencyGuardRejectsInvalidParameters(t *testing.T) {
	if _, err := NewIdempotencyGuard(0, time.Minute); err == nil {
		t.Fatal("NewIdempotencyGuard(0, ...) succeeded, want error")
	}
	if _, err := NewIdempotencyGuard(10, 0); err == nil {
		t.Fatal("NewIdempotencyGuard(..., 0) succeeded, want error")
	}
}

func TestIdempotencyGuardLifecycleAndBoundedEviction(t *testing.T) {
	now := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)
	guard, err := NewIdempotencyGuard(2, time.Minute, WithIdempotencyClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}

	if got := guard.Acquire("sub-1"); got != AcquireProceed {
		t.Fatalf("first Acquire(sub-1) = %v, want AcquireProceed", got)
	}
	if got := guard.Acquire("sub-1"); got != AcquireInFlight {
		t.Fatalf("concurrent Acquire(sub-1) = %v, want AcquireInFlight", got)
	}

	// Release allows retry.
	guard.Release("sub-1")
	if got := guard.Acquire("sub-1"); got != AcquireProceed {
		t.Fatalf("Acquire(sub-1) after Release = %v, want AcquireProceed", got)
	}

	// Complete marks sub-1 completed.
	guard.Complete("sub-1")
	if got := guard.Acquire("sub-1"); got != AcquireCompleted {
		t.Fatalf("Acquire(sub-1) after Complete = %v, want AcquireCompleted", got)
	}

	// Capacity bound = 2: adding sub-2 and sub-3 evicts sub-1.
	if got := guard.Acquire("sub-2"); got != AcquireProceed {
		t.Fatalf("Acquire(sub-2) = %v, want AcquireProceed", got)
	}
	guard.Complete("sub-2")

	if got := guard.Acquire("sub-3"); got != AcquireProceed {
		t.Fatalf("Acquire(sub-3) = %v, want AcquireProceed", got)
	}
	guard.Complete("sub-3")

	if got := guard.Acquire("sub-1"); got != AcquireProceed {
		t.Fatalf("Acquire(sub-1) after eviction = %v, want AcquireProceed", got)
	}
	guard.Release("sub-1")

	// TTL expiration allows sub-2 to proceed again.
	now = now.Add(2 * time.Minute)
	if got := guard.Acquire("sub-2"); got != AcquireProceed {
		t.Fatalf("Acquire(sub-2) after TTL = %v, want AcquireProceed", got)
	}
}

func TestIdempotencyGuardConcurrentRace(t *testing.T) {
	guard, err := NewIdempotencyGuard(16, time.Minute)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}

	var proceeds atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				id := fmt.Sprintf("sub-%d", i%10)
				if guard.Acquire(id) == AcquireProceed {
					proceeds.Add(1)
					if (worker+i)%3 == 0 {
						guard.Release(id)
					} else {
						guard.Complete(id)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	if proceeds.Load() == 0 {
		t.Fatal("expected at least one goroutine to proceed")
	}
}
