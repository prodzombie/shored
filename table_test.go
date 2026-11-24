package shored

import (
	"testing"
	"time"
)

func TestStoreWhileRunningKeepsValueOfFinishedRun(t *testing.T) {
	tbl := newTable[int]()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	_, _, r, started := tbl.acquire("answer", now, &run[int]{done: make(chan struct{})})
	if !started {
		t.Fatalf("acquire on an empty table: did not start a run")
	}
	tbl.complete("answer", r, entry[int]{value: 7, expiresAt: now.Add(time.Minute)}, true)

	tbl.storeWhileRunning("answer", r, entry[int]{value: 42, expiresAt: now.Add(time.Minute)})

	if e, ok := tbl.get("answer"); !ok || e.value != 7 {
		t.Fatalf("get after a late storeWhileRunning: got (%d, %t), want the finished run's (7, true)", e.value, ok)
	}
}
