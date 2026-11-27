package shored

import "context"

// Events holds the functions the cache calls when things happen to its keys,
// for logging and debugging. A nil function is not called. Each one receives
// the values of the context of the call that caused the event, but not its
// cancellation, and the key the event is about.
type Events struct {
	// Hit is called when Get or GetOrLoad finds a value.
	Hit func(ctx context.Context, key string)

	// Miss is called when Get or GetOrLoad finds no value, or only an expired
	// one, including when GetOrLoad joins a load already in progress.
	Miss func(ctx context.Context, key string)

	// Set is called for every call to Set, and when GetOrLoad stores the value
	// its loader returned.
	Set func(ctx context.Context, key string)

	// Delete is called for every call to Delete, even when key has no value.
	Delete func(ctx context.Context, key string)

	// Expire is called for every call to Expire, even when key has no value.
	Expire func(ctx context.Context, key string)

	// LoadSuccess is called when a loader started by GetOrLoad returns a
	// value. It receives the values of the context of the call that started
	// the loader.
	LoadSuccess func(ctx context.Context, key string)

	// BackgroundLoadSuccess is called instead of LoadSuccess when no caller
	// is waiting for the loader any more when it returns a value, as with an
	// eager refresh or once every caller has timed out or left.
	BackgroundLoadSuccess func(ctx context.Context, key string)
}

// WithEvents makes the cache report what happens to its keys to events.
// Unless WithSyncEvents is set, each function runs on its own goroutine, so
// the call that caused the event does not wait for it. A function that panics
// is stopped and its panic discarded.
func WithEvents(events Events) Option {
	return func(cfg *config) { cfg.events = events }
}

// WithSyncEvents makes event handlers run on the goroutine of the call that
// caused the event, before that call returns, so events of one call arrive in
// order. A slow handler then slows down that call.
func WithSyncEvents() Option {
	return func(cfg *config) { cfg.syncEvents = true }
}

// notify starts handler, if set, without waiting for it. The handler can run
// after the caller has returned, so it gets the caller's values but not its
// cancellation.
func (c *Cache[V]) notify(handler func(context.Context, string), ctx context.Context, key string) {
	if handler == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	if c.syncEvents {
		callSafely(handler, ctx, key)
		return
	}
	go func() {
		callSafely(handler, ctx, key)
		if c.onEventDone != nil {
			c.onEventDone()
		}
	}()
}

// callSafely calls handler and swallows its panic: a bug in a handler must not
// break the call that caused the event, nor crash the program, which an
// unrecovered panic on any goroutine does.
func callSafely(handler func(context.Context, string), ctx context.Context, key string) {
	defer func() { _ = recover() }()
	handler(ctx, key)
}
