package lifecycle

import (
	"context"
	"sync"
)

// Lifecycle owns admission, outstanding work tracking, loader registration
// and shutdown signaling for a cache.
type Lifecycle[K comparable] struct {
	mu      sync.Mutex
	closed  bool
	active  int
	done    chan struct{}
	loaders map[K]func()
	l2Done  <-chan struct{}
	stopL2  context.CancelFunc
}

// New returns an open Lifecycle.
func New[K comparable]() *Lifecycle[K] {
	return &Lifecycle[K]{done: make(chan struct{})}
}

// Close begins shutdown and requests cancellation of active loaders and shared
// L2 work. It is safe to call repeatedly and concurrently.
func (l *Lifecycle[K]) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true
	if l.stopL2 != nil {
		l.stopL2()
	}
	for _, cancel := range l.loaders {
		cancel()
	}
	if l.active == 0 {
		close(l.done)
	}
}

// Done closes after Close and all outstanding work finish.
func (l *Lifecycle[K]) Done() <-chan struct{} { return l.done }

// Admit records an admitted operation, reporting false after shutdown.
func (l *Lifecycle[K]) Admit() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	l.active++
	return true
}

// LeaveCall releases one admitted operation or hold.
func (l *Lifecycle[K]) LeaveCall() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active--
	if l.closed && l.active == 0 {
		close(l.done)
	}
}

// Hold records work that must finish before Done closes.
func (l *Lifecycle[K]) Hold() {
	l.mu.Lock()
	l.active++
	l.mu.Unlock()
}

// RegisterLoader tracks cancel under k. A loader registered after Close is
// canceled immediately.
func (l *Lifecycle[K]) RegisterLoader(k K, cancel func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		cancel()
	}
	if l.loaders == nil {
		l.loaders = make(map[K]func())
	}
	l.loaders[k] = cancel
}

// UnregisterLoader stops tracking the loader under k.
func (l *Lifecycle[K]) UnregisterLoader(k K) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.loaders, k)
}

// InitL2 creates the cancellation context for shared L2 reads and
// subscriptions.
func (l *Lifecycle[K]) InitL2() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	l.mu.Lock()
	l.stopL2 = cancel
	l.l2Done = ctx.Done()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		cancel()
	}
	return ctx
}

// L2Done reports the channel that closes when shared L2 work is canceled.
func (l *Lifecycle[K]) L2Done() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.l2Done
}
