package gateway

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

// TestAdmissionTraceConcurrentReservationsStayWithinLimit replays the
// counterexample that specs/admission.qnt finds when the limit check and the
// add are separate steps (check admission_check_then_add, property
// UsedWithinLimit): several requests read the same reserved total and all add
// to it. Many reservations start together behind a barrier; at most the pool
// may be admitted at once, whatever the interleaving.
func TestAdmissionTraceConcurrentReservationsStayWithinLimit(t *testing.T) {
	const work, pool, callers = 100, 200, 32
	for round := 0; round < 1000; round++ {
		m := &queryMemory{limit: pool}
		var admitted atomic.Int64
		var leases []*queryLease
		var mu sync.Mutex
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				lease, err := m.reserve(context.Background(), func() {}, work)
				if err != nil {
					return
				}
				admitted.Add(1)
				mu.Lock()
				leases = append(leases, lease)
				mu.Unlock()
			}()
		}
		close(start)
		wg.Wait()
		if n := admitted.Load(); n > pool/work || m.used.Load() != n*work {
			t.Fatalf("round %d: %d reservations admitted, %d bytes reserved, pool %d", round, n, m.used.Load(), pool)
		}
		for _, lease := range leases {
			lease.close()
		}
		if m.used.Load() != 0 {
			t.Fatalf("round %d: %d bytes left reserved", round, m.used.Load())
		}
	}
}
