package shored_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

const benchGroupSize = 8

func BenchmarkLoadDistinct(b *testing.B) {
	ctx := context.Background()
	var keys [benchGroupSize]string
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	var sumPeak int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		c := shored.New[int]()
		var group sync.WaitGroup
		var mu sync.Mutex
		var active, peak int
		var loads [benchGroupSize]int
		b.StartTimer()
		for i, key := range keys {
			group.Add(1)
			go func() {
				defer group.Done()
				v, err := c.GetOrLoad(ctx, key, func(context.Context) (int, error) {
					mu.Lock()
					loads[i]++
					active++
					peak = max(peak, active)
					mu.Unlock()
					time.Sleep(time.Millisecond)
					mu.Lock()
					active--
					mu.Unlock()
					return i, nil
				})
				if err != nil || v != i {
					b.Errorf("load %q = (%d, %v), want %d", key, v, err, i)
				}
			}()
		}
		group.Wait()
		b.StopTimer()
		c.Close()
		<-c.Done()
		for i, n := range loads {
			if n != 1 {
				b.Fatalf("key %q loaded %d times, want one", keys[i], n)
			}
		}
		sumPeak += int64(peak)
		b.StartTimer()
	}
	b.ReportMetric(benchGroupSize, "callers/op")
	b.ReportMetric(float64(sumPeak)/float64(b.N), "peak-loads/op")
}

func BenchmarkLoadShared(b *testing.B) {
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		joined := make(chan struct{})
		var joins, loads atomic.Int32
		c := shored.New[int](shored.WithOnJoin(func() {
			if joins.Add(1) == benchGroupSize-1 {
				close(joined)
			}
		}))
		groupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		loader := func(context.Context) (int, error) {
			loads.Add(1)
			select {
			case <-joined:
				return 42, nil
			case <-groupCtx.Done():
				return 0, groupCtx.Err()
			}
		}
		var group sync.WaitGroup
		b.StartTimer()
		for range benchGroupSize {
			group.Add(1)
			go func() {
				defer group.Done()
				if v, err := c.GetOrLoad(groupCtx, "shared", loader); err != nil || v != 42 {
					b.Errorf("shared load = (%d, %v), want 42", v, err)
				}
			}()
		}
		group.Wait()
		b.StopTimer()
		cancel()
		c.Close()
		<-c.Done()
		if loads.Load() != 1 || joins.Load() != benchGroupSize-1 {
			b.Fatalf("got %d loads and %d joins", loads.Load(), joins.Load())
		}
		b.StartTimer()
	}
	b.ReportMetric(benchGroupSize, "callers/op")
}
