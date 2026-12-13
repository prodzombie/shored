package shored

import (
	"sync"
	"testing"
	"time"
)

func policyFixture(size int, keys ...string) *table[int] {
	t := newTable[int]()
	t.policy = newPolicy(size)
	now := time.Now()
	for i, k := range keys {
		t.set(now, k, entry[int]{value: i, expiresAt: now.Add(time.Hour)})
	}
	return t
}

// This benchmark variant moves frequency and recency maintenance to
// one worker. Values and capacity decisions remain in the real table.
const policyBatch = 32

type bufferedPolicy struct {
	table            *table[int]
	records          chan string
	done             chan struct{}
	applied, batches int // read only after drain
}

func newBufferedPolicy(t *table[int]) *bufferedPolicy {
	b := &bufferedPolicy{table: t, records: make(chan string, policyBatch), done: make(chan struct{})}
	go b.run()
	return b
}

func (b *bufferedPolicy) get(key string) (entry[int], bool) {
	b.table.mu.RLock()
	e, ok := b.table.lookup(key)
	b.table.mu.RUnlock()
	b.records <- key
	return e, ok
}

// The owner joins all producers before calling drain.
func (b *bufferedPolicy) drain() {
	close(b.records)
	<-b.done
}

func (b *bufferedPolicy) run() {
	defer close(b.done)
	batch := make([]string, 0, policyBatch)
	for k := range b.records {
		batch = append(batch, k)
		if len(batch) == policyBatch {
			b.apply(batch)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		b.apply(batch)
	}
}

func (b *bufferedPolicy) apply(batch []string) {
	b.table.mu.Lock()
	for _, k := range batch {
		b.table.policy.freq.record(k)
		b.table.policy.touch(k)
	}
	b.table.mu.Unlock()
	b.batches++
	b.applied += len(batch)
}

func TestBufferedPolicyDrains(t *testing.T) {
	table := policyFixture(32, "a", "b", "c", "d")
	recorder := newBufferedPolicy(table)
	var producers sync.WaitGroup
	for i, k := range []string{"b", "c", "d", "missing"} {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for range 16 {
				e, ok := recorder.get(k)
				if ok != (k != "missing") || ok && e.value != i+1 {
					t.Errorf("%q = %d, %t", k, e.value, ok)
				}
			}
		}()
	}
	producers.Wait()
	recorder.get("a")
	recorder.drain()
	if recorder.applied != 65 || recorder.batches != 3 {
		t.Fatalf("processed %d in %d batches, want 65 in 3", recorder.applied, recorder.batches)
	}
	for _, k := range []string{"b", "c", "d", "missing"} {
		if got := table.policy.freq.estimate(k); got < 16 {
			t.Errorf("frequency(%q) = %d", k, got)
		}
	}
	if got := table.policy.order.Front().Value.(*resident).key; got != "a" {
		t.Errorf("most recent = %q", got)
	}
}
