package shored

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored/internal/policy"
)

func policyFixture(size int, keys ...string) *table[int] {
	t := newTable[int]()
	t.policy = policy.New(size)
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
	records          chan policy.Access
	drop             bool
	batchSize        int
	dropped          atomic.Int64
	done             chan struct{}
	applied, batches int // read only after drain
}

func newBufferedPolicy(t *table[int], size int, drop bool) *bufferedPolicy {
	b := &bufferedPolicy{table: t, records: make(chan policy.Access, policyBatch), done: make(chan struct{}), batchSize: size, drop: drop}
	go b.run()
	return b
}

func (b *bufferedPolicy) get(key string) (entry[int], bool) {
	b.table.mu.RLock()
	e, ok := b.table.lookup(key)
	record := b.table.policy.Capture(key)
	b.table.mu.RUnlock()
	if b.drop {
		select {
		case b.records <- record:
		default:
			b.dropped.Add(1)
		}
	} else {
		b.records <- record
	}
	return e, ok
}

// The owner joins all producers before calling drain.
func (b *bufferedPolicy) drain() {
	close(b.records)
	<-b.done
}

func (b *bufferedPolicy) run() {
	defer close(b.done)
	batch := make([]policy.Access, 0, b.batchSize)
	for k := range b.records {
		batch = append(batch, k)
		if len(batch) == b.batchSize {
			b.apply(batch)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		b.apply(batch)
	}
}

func (b *bufferedPolicy) apply(batch []policy.Access) {
	b.table.mu.Lock()
	p := b.table.policy
	for _, a := range batch {
		p.Apply(a)
	}
	b.table.mu.Unlock()
	b.batches++
	b.applied += len(batch)
}

func mostRecent(t *testing.T, tbl *table[int]) string {
	t.Helper()
	tbl.mu.RLock()
	defer tbl.mu.RUnlock()
	for key := range tbl.policy.Residents() {
		return key
	}
	t.Fatal("expected a resident")
	return ""
}

func TestBufferedPolicyDrains(t *testing.T) {
	table := policyFixture(4, "a", "b", "c", "d")
	recorder := newBufferedPolicy(table, policyBatch, false)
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
	if got := mostRecent(t, table); got != "a" {
		t.Errorf("most recent = %q", got)
	}
	now := time.Now()
	for _, key := range []string{"b", "c", "d"} {
		table.get(key)
	}
	table.mu.Lock()
	defer table.mu.Unlock()
	if !table.store(now, "missing", entry[int]{expiresAt: now.Add(time.Hour)}, false) {
		t.Error("recorded misses should displace the less frequently requested a")
	}
	if _, ok := table.entries["a"]; ok {
		t.Error("least recent entry a survived admission")
	}
}

func TestBufferedPolicyReplacement(t *testing.T) {
	for _, hit := range []bool{false, true} {
		table := policyFixture(2)
		now := time.Now()
		put := func(key string, value int) {
			table.set(now, key, entry[int]{value: value, expiresAt: now.Add(time.Hour)})
		}
		if hit {
			put("a", 1)
		}
		recorder := newBufferedPolicy(table, policyBatch, false)
		recorder.get("a")
		table.remove("a")
		put("a", 2)
		put("b", 3)
		recorder.drain()
		if got := mostRecent(t, table); got != "b" {
			t.Errorf("original hit %t: delayed record moved %q ahead of b", hit, got)
		}
	}
}

func TestBufferedPolicyFullQueue(t *testing.T) {
	table := policyFixture(2, "a", "b")
	recorder := &bufferedPolicy{table: table, records: make(chan policy.Access, 1), done: make(chan struct{}), drop: true, batchSize: policyBatch}
	recorder.get("a")
	if e, ok := recorder.get("b"); !ok || e.value != 1 {
		t.Errorf("overloaded read = %d, %t", e.value, ok)
	}
	go recorder.run()
	recorder.drain()
	if recorder.applied != 1 || recorder.dropped.Load() != 1 {
		t.Fatalf("applied %d, dropped %d", recorder.applied, recorder.dropped.Load())
	}
	if got := mostRecent(t, table); got != "a" {
		t.Errorf("expected only a to move, got %q", got)
	}
	if len(table.entries) != 2 {
		t.Fatal("dropped access changed residency")
	}
}

func TestPolicyBatchSize(t *testing.T) {
	for _, size := range []int{1, policyBatch} {
		table := policyFixture(2, "a", "b")
		recorder := newBufferedPolicy(table, size, false)
		for i := range 33 {
			k := "a"
			if i%2 == 1 {
				k = "b"
			}
			recorder.get(k)
		}
		recorder.drain()
		if recorder.batches != (33+size-1)/size || recorder.applied != 33 || recorder.dropped.Load() != 0 {
			t.Errorf("size %d: %d batches for %d applied", size, recorder.batches, recorder.applied)
		}
		if mostRecent(t, table) != "a" {
			t.Errorf("size %d lost last hit", size)
		}
	}
}

type policyVariant struct {
	name string
	size int
	drop bool
}

var policyVariants = []policyVariant{
	{"Sync", 0, false},
	{"Single", 1, false},
	{"Batch", policyBatch, false},
	{"Drop", policyBatch, true},
}

func (v policyVariant) begin(t *table[int]) (func(string) (entry[int], bool), *bufferedPolicy) {
	if v.size == 0 {
		return t.get, nil
	}
	worker := newBufferedPolicy(t, v.size, v.drop)
	return worker.get, worker
}

type policyStats struct{ batches, dropped int }

func (w *bufferedPolicy) finish(b *testing.B, requests int) policyStats {
	if w == nil {
		return policyStats{batches: requests}
	}
	w.drain()
	dropped := int(w.dropped.Load())
	if w.applied+dropped != requests || !w.drop && dropped != 0 || w.batches != (w.applied+w.batchSize-1)/w.batchSize {
		b.Fatalf("%d requests, %d applied, %d dropped in %d batches", requests, w.applied, dropped, w.batches)
	}
	return policyStats{w.batches, dropped}
}

func (s policyStats) report(b *testing.B) {
	b.ReportMetric(float64(s.batches)/float64(b.N), "batches/op")
	b.ReportMetric(float64(s.dropped)/float64(b.N), "drops/op")
}

func BenchmarkPolicyReads(b *testing.B) {
	const size = 1 << 14
	keys := make([]string, size)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}
	for _, traffic := range []string{"Hot", "Disjoint"} {
		for _, variant := range policyVariants {
			b.Run(traffic+"/"+variant.name, func(b *testing.B) {
				table := policyFixture(size, keys...)
				now := time.Now()
				workers := runtime.GOMAXPROCS(0)
				if workers > size {
					b.Fatal("more workers than keys")
				}
				var next atomic.Int64
				b.ReportAllocs()
				b.ResetTimer()
				get, worker := variant.begin(table)
				b.RunParallel(func(pb *testing.PB) {
					id := int(next.Add(1) - 1)
					begin, end := id*size/workers, (id+1)*size/workers
					if traffic == "Hot" {
						begin, end = 0, 1
					}
					i := begin
					for pb.Next() {
						e, ok := get(keys[i])
						if !ok || e.value != i || !e.isFresh(now) {
							b.Errorf("key %q = %d, hit %t", keys[i], e.value, ok)
							return
						}
						i++
						if i == end {
							i = begin
						}
					}
				})
				stats := worker.finish(b, b.N)
				b.StopTimer()
				stats.report(b)
			})
		}
	}
}

type policyRequest struct {
	key string
	id  int
}

// Keep BenchmarkReuseScan's key order. The second trace only changes
// which hot set each round reuses.
func policyTrace(shifting bool) []policyRequest {
	var trace []policyRequest
	for round := range 4 {
		for i := range 64 {
			id := i % 16
			if shifting {
				id += round * 16
			}
			trace = append(trace, policyRequest{"hot-" + strconv.Itoa(id), id})
		}
		for i := range 32 {
			trace = append(trace, policyRequest{"scan-" + strconv.Itoa(round) + "-" + strconv.Itoa(i), 64 + round*32 + i})
		}
	}
	return trace
}

func BenchmarkPolicyReplay(b *testing.B) {
	for _, trace := range []string{"Reuse", "Shifting"} {
		requests := policyTrace(trace == "Shifting")
		if len(requests) != 384 {
			b.Fatalf("invalid trace of %d keys", len(requests))
		}
		for _, variant := range policyVariants {
			b.Run(trace+"/"+variant.name, func(b *testing.B) {
				now := time.Now()
				deadline := now.Add(time.Hour)
				var total policyStats
				var hits int
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					t := policyFixture(32)
					b.StartTimer()
					get, worker := variant.begin(t)
					for _, q := range requests {
						if e, ok := get(q.key); ok {
							if e.value != q.id || !e.isFresh(now) {
								b.Fatalf("wrong value %d for %q", e.value, q.key)
							}
							hits++
							continue
						}
						t.mu.Lock()
						t.store(now, q.key, entry[int]{value: q.id, expiresAt: deadline}, false)
						n := len(t.entries)
						t.mu.Unlock()
						if n > 32 {
							b.Fatalf("capacity exceeded: %d", n)
						}
					}
					stats := worker.finish(b, len(requests))
					total.batches += stats.batches
					total.dropped += stats.dropped
				}
				total.report(b)
				h := float64(hits) / float64(b.N)
				b.ReportMetric(float64(len(requests)), "requests/op")
				b.ReportMetric(h, "hits/op")
				b.ReportMetric(float64(len(requests))-h, "loads/op")
			})
		}
	}
}
