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

func TestLoadSlotsHonorCancellation(t *testing.T) {
	slots := make(loadSlots, 2)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	limited := slots.limit(func(context.Context) (int, error) {
		entered <- struct{}{}
		<-release
		return 42, nil
	})
	done := make(chan int, 2)
	for range 2 {
		go func() {
			v, _ := limited(context.Background())
			done <- v
		}()
		receive(t, entered, "load admitted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	queued := make(chan error, 1)
	go func() {
		_, err := limited(ctx)
		queued <- err
	}()
	cancel()
	if err := receive(t, queued, "canceled waiter"); err != context.Canceled {
		t.Errorf("queued load returned %v, want context.Canceled", err)
	}
	close(release)
	for range 2 {
		if v := receive(t, done, "load result"); v != 42 {
			t.Errorf("load = %d, want 42", v)
		}
	}
	if len(entered) != 0 || len(slots) != 0 {
		t.Errorf("unexpected starts %d, retained slots %d", len(entered), len(slots))
	}
}

// Only source calls consume a slot. Callers joining a load do not.
type loadSlots chan struct{}

func (s loadSlots) limit(load shored.Loader[int]) shored.Loader[int] {
	return func(ctx context.Context) (int, error) {
		select {
		case s <- struct{}{}:
			defer func() { <-s }()
			return load(ctx)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func BenchmarkLoadDistinct(b *testing.B) {
	benchmarkDistinct(b, nil)
}

func BenchmarkLoadLimited(b *testing.B) {
	benchmarkDistinct(b, make(loadSlots, 2))
}

func benchmarkDistinct(b *testing.B, slots loadSlots) {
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
				load := func(context.Context) (int, error) {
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
				}
				if slots != nil {
					load = slots.limit(load)
				}
				v, err := c.GetOrLoad(ctx, key, load)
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
		if slots != nil && (peak > cap(slots) || len(slots) != 0) {
			b.Fatalf("peak %d, retained slots %d", peak, len(slots))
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
