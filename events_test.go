package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestGetReportsHit(t *testing.T) {
	ctx := context.Background()
	hits := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) { hits <- key },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}

	if key := receive(t, hits, "the Hit event"); key != "answer" {
		t.Fatalf("Hit: got key %q, want %q", key, "answer")
	}
}

func TestGetReportsMissForExpiredValue(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	misses := make(chan string, 1)
	c := shored.New[int](shored.WithClock(clock), shored.WithEvents(shored.Events{
		Miss: func(ctx context.Context, key string) { misses <- key },
	}))

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(time.Second)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(time.Second + time.Nanosecond)
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}

	if key := receive(t, misses, "the Miss event"); key != "answer" {
		t.Fatalf("Miss: got key %q, want %q", key, "answer")
	}
}
