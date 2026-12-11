package shored_test

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

// benchKeyCount is how many keys a benchmark stores. It is a power of two, so
// the next key is picked with a mask instead of a division.
const benchKeyCount = 1 << 14

func BenchmarkGetHitDisjoint(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	workers := runtime.GOMAXPROCS(0)
	if workers > len(keys) {
		b.Fatalf("%d workers exceed %d available keys", workers, len(keys))
	}
	ranges := make([][]string, workers)
	for id := range ranges {
		ranges[id] = keys[id*len(keys)/workers : (id+1)*len(keys)/workers]
	}
	var next atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := int(next.Add(1) - 1)
		keys := ranges[id]
		base := id * benchKeyCount / workers
		i := 0
		for pb.Next() {
			if v, ok, err := c.Get(ctx, keys[i]); err != nil || !ok || v != base+i {
				b.Errorf("Get %q = (%d, %t, %v), want %d", keys[i], v, ok, err, base+i)
				return
			}
			i++
			if i == len(keys) {
				i = 0
			}
		}
	})
	b.ReportMetric(float64(workers), "workers")
}

// newBenchCache returns a cache holding a value for each of the keys it
// returns. The values stay fresh for an hour, so however long a benchmark runs
// it keeps measuring hits.
func newBenchCache() (*shored.Cache[int], []string) {
	c := shored.New[int](shored.WithDefaultTTL(time.Hour))
	keys := make([]string, benchKeyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
		c.Set(context.Background(), keys[i], i)
	}
	return c, keys
}

func BenchmarkGetHit(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	b.ReportAllocs()

	// The keys were built above, before the loop: b.Loop times only its body.
	i := 0
	for b.Loop() {
		if _, ok, _ := c.Get(ctx, keys[i&(benchKeyCount-1)]); !ok {
			b.Fatalf("Get %q: got a miss, want a hit", keys[i&(benchKeyCount-1)])
		}
		i++
	}
}

func BenchmarkGetOrLoadHit(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	// A hit never calls the loader. If it is called anyway, its -1 is caught
	// below, since every stored value is non-negative.
	loader := func(context.Context) (int, error) { return -1, nil }
	b.ReportAllocs()

	i := 0
	for b.Loop() {
		key := i & (benchKeyCount - 1)
		if v, err := c.GetOrLoad(ctx, keys[key], loader); err != nil || v != key {
			b.Fatalf("GetOrLoad %q: got (%d, %v), want the stored (%d, nil)", keys[key], v, err, key)
		}
		i++
	}
}

// BenchmarkSetStored replaces values that are already stored, so the cache
// does not grow while it is measured.
func BenchmarkSetStored(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	b.ReportAllocs()

	i := 0
	for b.Loop() {
		key := i & (benchKeyCount - 1)
		if err := c.Set(ctx, keys[key], key); err != nil {
			b.Fatalf("Set %q: unexpected error: %v", keys[key], err)
		}
		i++
	}
}

func BenchmarkGetHitParallel(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	b.ReportAllocs()

	// RunParallel starts GOMAXPROCS goroutines and shares b.N iterations among
	// them, so ns/op is wall time divided by the total: it drops as cores are
	// added, until they contend.
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, ok, _ := c.Get(ctx, keys[i&(benchKeyCount-1)]); !ok {
				// Fatalf may only be called from the benchmark's own goroutine.
				b.Errorf("Get %q: got a miss, want a hit", keys[i&(benchKeyCount-1)])
				return
			}
			i++
		}
	})
}

func BenchmarkGetOrLoadHitParallel(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	loader := func(context.Context) (int, error) { return -1, nil }
	b.ReportAllocs()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := i & (benchKeyCount - 1)
			if v, err := c.GetOrLoad(ctx, keys[key], loader); err != nil || v != key {
				b.Errorf("GetOrLoad %q: got (%d, %v), want the stored (%d, nil)", keys[key], v, err, key)
				return
			}
			i++
		}
	})
}

func BenchmarkSetStoredParallel(b *testing.B) {
	ctx := context.Background()
	c, keys := newBenchCache()
	b.ReportAllocs()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := i & (benchKeyCount - 1)
			if err := c.Set(ctx, keys[key], key); err != nil {
				b.Errorf("Set %q: unexpected error: %v", keys[key], err)
				return
			}
			i++
		}
	})
}
