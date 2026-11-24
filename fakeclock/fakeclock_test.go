package fakeclock_test

import (
	"sync"
	"testing"
	"time"

	"github.com/prodzombie/shored/fakeclock"
)

func TestConcurrentNowAndAdvanceAreSafe(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := fakeclock.New(start)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			clock.Advance(time.Second)
		}()
		go func() {
			defer wg.Done()
			_ = clock.Now()
		}()
	}
	wg.Wait()

	if got, want := clock.Now(), start.Add(50*time.Second); !got.Equal(want) {
		t.Fatalf("Now after 50 concurrent advances of 1s: got %v, want %v", got, want)
	}
}
