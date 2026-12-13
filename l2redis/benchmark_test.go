package l2redis_test

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/l2redis"
)

// Each group starts with an empty L1 and the same populated Redis key.
// A single caller provides a control for the cost of sharing a read.
func BenchmarkRedisColdGet(b *testing.B) {
	ctx := b.Context()
	clients := server(b)
	store := &countedReads{Store: l2redis.New(clients(), "cold-get")}
	if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("42"), ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		b.Fatal(err)
	}
	// Isolate demand reads from Pub/Sub connection setup.
	option := shored.WithL2(struct{ shored.L2Store }{store})
	for _, callers := range []int{1, 64} {
		b.Run(strconv.Itoa(callers), func(b *testing.B) {
			var reads int64
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				c := shored.New[int](option)
				store.reads.Store(0)
				check := func() {
					if v, ok, err := c.Get(ctx, "k"); err != nil || !ok || v != 42 {
						b.Errorf("Get = %d, %t, %v", v, ok, err)
					}
				}
				if callers == 1 {
					b.StartTimer()
					check()
				} else {
					start := make(chan struct{})
					var ready, finished sync.WaitGroup
					ready.Add(callers)
					finished.Add(callers)
					for range callers {
						go func() {
							defer finished.Done()
							ready.Done()
							<-start
							check()
						}()
					}
					ready.Wait()
					b.StartTimer()
					close(start)
					finished.Wait()
				}
				b.StopTimer()
				c.Close()
				<-c.Done()
				reads += int64(store.reads.Load())
				b.StartTimer()
			}
			b.ReportMetric(float64(callers), "callers/op")
			b.ReportMetric(float64(reads)/float64(b.N), "reads/op")
		})
	}
}
