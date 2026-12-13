package shored

import (
	"hash/maphash"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// The control hashes keys too so the comparison isolates partitioning.
type readShards struct {
	seed   maphash.Seed
	tables []*table[int]
}

func newReadShards(n int) readShards {
	s := readShards{seed: maphash.MakeSeed(), tables: make([]*table[int], n)}
	for i := range s.tables {
		s.tables[i] = newTable[int]()
	}
	return s
}

func (s readShards) route(key string) *table[int] {
	return s.tables[maphash.String(s.seed, key)&uint64(len(s.tables)-1)]
}

func BenchmarkReadLocks(b *testing.B) {
	for _, scope := range []string{"Table", "Lifecycle"} {
		for _, traffic := range []string{"Hot", "Disjoint"} {
			for _, n := range []int{1, 16} {
				b.Run(scope+"/"+traffic+"/"+strconv.Itoa(n), func(b *testing.B) {
					const size = 1 << 14
					now := time.Now()
					s := newReadShards(n)
					owner := New[int]()
					keys := make([]string, size)
					for i := range keys {
						key := "key-" + strconv.Itoa(i)
						keys[i] = key
						s.route(key).set(now, key, entry[int]{value: i, expiresAt: now.Add(time.Hour)})
					}
					workers := runtime.GOMAXPROCS(0)
					if workers > size {
						b.Fatal("more workers than keys")
					}
					var next atomic.Int64
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						id := int(next.Add(1) - 1)
						begin, end := id*size/workers, (id+1)*size/workers
						if traffic == "Hot" {
							begin, end = 0, 1
						}
						i := begin
						for pb.Next() {
							if scope == "Lifecycle" && !owner.admit() {
								b.Error("unexpected shutdown")
								return
							}
							e, ok := s.route(keys[i]).get(keys[i])
							if scope == "Lifecycle" {
								owner.leaveCall()
							}
							if !ok || e.value != i || !e.isFresh(now) {
								b.Errorf("read %q: value %d, hit %t", keys[i], e.value, ok)
								return
							}
							i++
							if i == end {
								i = begin
							}
						}
					})
					b.StopTimer()
					owner.Close()
					<-owner.Done()
				})
			}
		}
	}
}

func TestDisjointShardReadDuringWrite(t *testing.T) {
	s := newReadShards(16)
	busy := s.route("busy")
	var key string
	for i := range 256 {
		key = strconv.Itoa(i)
		if s.route(key) != busy {
			break
		}
	}
	now := time.Now()
	s.route(key).set(now, key, entry[int]{value: 42, expiresAt: now.Add(time.Hour)})
	busy.mu.Lock()
	defer busy.mu.Unlock()
	done := make(chan bool, 1)
	go func() {
		e, ok := s.route(key).get(key)
		done <- ok && e.value == 42 && e.isFresh(now)
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("lookup in another shard lost its value")
		}
	case <-time.After(time.Second):
		t.Fatal("write to an independent shard blocked the read")
	}
}
