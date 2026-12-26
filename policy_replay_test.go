package shored

import (
	"testing"
	"time"

	"github.com/prodzombie/shored/internal/policy"
)

// Both sequences contain exactly the same requests. Only the starting
// point changes. Delay the worker to isolate the effect of queue loss
// from variations in how goroutines happen to be scheduled.
func TestPausedPolicyReplay(t *testing.T) {
	trace := policyTrace(false)
	split := len(trace) - 32
	coldFirst := append(append([]policyRequest{}, trace[split:]...), trace[:split]...)
	for _, tc := range []struct {
		requests []policyRequest
		hits     int
	}{{trace, 240}, {coldFirst, 0}} {
		hits, dropped := replayWithPausedWorker(t, tc.requests)
		if hits != tc.hits || dropped != 352 {
			t.Errorf("first key %q: %d hits, %d lost records, want %d and 352", tc.requests[0].key, hits, dropped, tc.hits)
		}
	}
}

func replayWithPausedWorker(t *testing.T, requests []policyRequest) (int, int64) {
	t.Helper()
	table := policyFixture(32)
	worker := &bufferedPolicy{
		table: table, records: make(chan policy.Access, policyBatch), done: make(chan struct{}),
		batchSize: policyBatch, drop: true,
	}
	hits := 0
	now := time.Now()
	for _, q := range requests {
		if e, ok := worker.get(q.key); ok {
			if e.value != q.id {
				t.Fatalf("wrong value %d for %q", e.value, q.key)
			}
			hits++
			continue
		}
		table.mu.Lock()
		table.store(now, q.key, entry[int]{value: q.id, expiresAt: now.Add(time.Hour)}, false)
		table.mu.Unlock()
		if len(table.entries) > 32 {
			t.Fatal("capacity exceeded")
		}
	}
	go worker.run()
	worker.drain()
	if worker.applied != policyBatch {
		t.Fatalf("processed %d updates", worker.applied)
	}
	return hits, worker.dropped.Load()
}
