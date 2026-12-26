package lifecycle

import (
	"context"
	"sync"
)

// Group tracks admitted calls and the work they start. K identifies an
// individual load, since several loads for one cache key can overlap.
type Group[K comparable] struct {
	mu     sync.Mutex
	closed bool
	active int
	done   chan struct{}
	stop   context.CancelFunc
	loads  map[K]context.CancelFunc
}

func New[K comparable](stop context.CancelFunc) Group[K] {
	return Group[K]{done: make(chan struct{}), stop: stop}
}

func (g *Group[K]) Done() <-chan struct{} { return g.done }

func (g *Group[K]) Admit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.active++
	return true
}

// Hold extends an existing call's lifetime to cover its background work.
// Each successful Admit and each Hold requires one Release.
func (g *Group[K]) Hold() {
	g.mu.Lock()
	g.active++
	g.mu.Unlock()
}

func (g *Group[K]) Release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	if g.closed && g.active == 0 {
		close(g.done)
	}
}

func (g *Group[K]) Register(load K, cancel context.CancelFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		cancel()
		return
	}
	if g.loads == nil {
		g.loads = make(map[K]context.CancelFunc)
	}
	g.loads[load] = cancel
}

func (g *Group[K]) Unregister(load K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.loads, load)
}

func (g *Group[K]) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	if g.stop != nil {
		g.stop()
	}
	for _, cancel := range g.loads {
		cancel()
	}
	g.loads = nil
	if g.active == 0 {
		close(g.done)
	}
}
