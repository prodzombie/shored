package shored_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

// benchKeyCount is how many keys a benchmark stores. It is a power of two, so
// the next key is picked with a mask instead of a division.
const benchKeyCount = 1 << 14

func BenchmarkGetHit(b *testing.B) {
	ctx := context.Background()
	// The values stay fresh for an hour, so however long the benchmark runs
	// it keeps measuring hits.
	c := shored.New[int](shored.WithDefaultTTL(time.Hour))
	keys := make([]string, benchKeyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
		c.Set(ctx, keys[i], i)
	}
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
