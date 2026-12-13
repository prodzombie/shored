package shored_test

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

// Only background refreshes use versioned reads in this Get-only trace.
type burstStore struct {
	*notifiedStore
	release   chan struct{}
	refreshes atomic.Int32
}

func (s *burstStore) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	s.refreshes.Add(1)
	e, ok, err := s.Get(ctx, key)
	<-s.release
	return e, "v", ok, err
}

func (s *burstStore) SetIfVersion(context.Context, string, shored.L2Entry, string) (bool, error) {
	panic("unexpected loader publication")
}

// Hold background reads until the listener processes the entire burst.
// Demand then revisits either a sparse subset of keys or all of them.
func BenchmarkBackplaneBurst(b *testing.B) {
	const size = 256
	var keys [size]string
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	for _, stride := range []int{16, 1} {
		for _, limit := range []int{0, 16, size} {
			b.Run(fmt.Sprintf("revisit%d/limit%d", size/stride, limit), func(b *testing.B) {
				ctx := b.Context()
				var background, demand int64
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					raw := &memoryStore{}
					bus := &burstStore{notifiedStore: &notifiedStore{L2Store: raw}, release: make(chan struct{})}
					c := shored.New[int](shored.WithL2(bus), shored.WithBackplaneRefreshLimit(limit))
					next := shored.L2Entry{Value: []byte("2"), ExpiresAt: time.Now().Add(time.Hour)}
					for _, key := range keys {
						if err := c.Set(ctx, key, 1); err != nil {
							b.Fatal(err)
						}
						if err := raw.Set(ctx, key, next); err != nil {
							b.Fatal(err)
						}
					}
					b.StartTimer()
					for _, key := range keys {
						bus.messages <- shored.L2Notification{Key: key, Action: shored.L2Set}
					}
					bus.messages <- shored.L2Notification{} // Wait for the last invalidation.
					close(bus.release)
					for i := 0; i < size; i += stride {
						if v, ok, err := c.Get(ctx, keys[i]); err != nil || !ok || v != 2 {
							b.Errorf("Get(%q) = %d, %t, %v", keys[i], v, ok, err)
						}
					}
					c.Close()
					<-c.Done()
					b.StopTimer()
					n := int(bus.refreshes.Load())
					d := int(raw.reads.Load()) - n
					if n != limit || d != (size-limit)/stride {
						b.Fatalf("background = %d, demand = %d, want %d and %d", n, d, limit, (size-limit)/stride)
					}
					background += int64(n)
					demand += int64(d)
					b.StartTimer()
				}
				b.ReportMetric(float64(background)/float64(b.N), "refreshes/op")
				b.ReportMetric(float64(demand)/float64(b.N), "demand-reads/op")
			})
		}
	}
}
