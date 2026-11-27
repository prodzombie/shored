package shored_test

import (
	"context"
	"testing"

	"github.com/prodzombie/shored"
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
