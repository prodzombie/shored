package shored_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

func BenchmarkReuseScan(b *testing.B) {
	ctx := context.Background()
	var trace []string
	for round := range 4 {
		for i := range 64 {
			trace = append(trace, fmt.Sprintf("hot-%d", i%16))
		}
		for i := range 32 {
			trace = append(trace, fmt.Sprintf("scan-%d-%d", round, i))
		}
	}
	var totalLoads int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		c := shored.New[int](shored.WithDefaultTTL(time.Hour))
		loads := 0
		loader := func(context.Context) (int, error) {
			loads++
			return 42, nil
		}
		b.StartTimer()
		for _, key := range trace {
			if v, err := c.GetOrLoad(ctx, key, loader); err != nil || v != 42 {
				b.Fatalf("load %q = (%d, %v), want 42", key, v, err)
			}
		}
		b.StopTimer()
		c.Close()
		<-c.Done()
		totalLoads += int64(loads)
		b.StartTimer()
	}
	loads := float64(totalLoads) / float64(b.N)
	b.ReportMetric(float64(len(trace)), "requests/op")
	b.ReportMetric(float64(len(trace))-loads, "hits/op")
	b.ReportMetric(loads, "loads/op")
}
