package shored_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

const benchGroupSize = 8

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
