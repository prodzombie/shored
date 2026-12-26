package lifecycle

import (
	"context"
	"testing"
)

func TestCloseCancelsActiveAndLateLoadsButWaitsForWork(t *testing.T) {
	shared, stop := context.WithCancel(t.Context())
	g := New[int](stop)
	if !g.Admit() {
		t.Fatal("first call rejected")
	}
	load, cancel := context.WithCancel(t.Context())
	defer cancel()
	g.Register(1, cancel)
	finished, release := context.WithCancel(t.Context())
	defer release()
	g.Register(2, release)
	g.Unregister(2)
	done := g.Done()
	g.Close()
	if g.Admit() || shared.Err() == nil || load.Err() == nil || finished.Err() != nil {
		t.Fatal("shutdown must reject calls and cancel only outstanding work")
	}
	late, cancelLate := context.WithCancel(t.Context())
	defer cancelLate()
	g.Register(3, cancelLate)
	if late.Err() == nil {
		t.Fatal("a load registered during shutdown must be canceled")
	}
	g.Hold()
	g.Release()
	g.Close()
	select {
	case <-done:
		t.Fatal("shutdown completed with work outstanding")
	default:
	}
	g.Release()
	select {
	case <-done:
	default:
		t.Fatal("last release did not complete shutdown")
	}
}
