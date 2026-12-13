package shored

import (
	"context"
	"testing"
	"time"
)

func TestStoreWhileRunningKeepsValueOfFinishedRun(t *testing.T) {
	tbl := newTable[int]()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	fresh, _ := newRun[int](context.Background(), "answer", callConfig{})
	defer fresh.cancel()

	_, _, r, started := tbl.acquire(now, fresh, 1)
	if !started {
		t.Fatalf("acquire on an empty table: did not start a run")
	}
	tbl.complete(now, r, entry[int]{value: 7, expiresAt: now.Add(time.Minute)}, true, false)

	tbl.storeWhileRunning(now, r, entry[int]{value: 42, expiresAt: now.Add(time.Minute)})

	if e, ok := tbl.get("answer"); !ok || e.value != 7 {
		t.Fatalf("get after a late storeWhileRunning: got (%d, %t), want the finished run's (7, true)", e.value, ok)
	}
}
