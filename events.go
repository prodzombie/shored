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

	// LoadError is called with err when a loader started by GetOrLoad fails:
	// it returns an error, panics or exits without returning. It receives the
	// values of the context of the call that started the loader.
	LoadError func(ctx context.Context, key string, err error)

	// BackgroundLoadError is called instead of LoadError when no caller is
	// waiting for the loader any more when it fails, as with an eager refresh
	// or once every caller has timed out or left.
	BackgroundLoadError func(ctx context.Context, key string, err error)

	// Refresh is called when a GetOrLoad hit on a value due for refresh
	// starts its eager refresh. How the refresh ends is reported by
	// BackgroundLoadSuccess or BackgroundLoadError.
	Refresh func(ctx context.Context, key string)

	// LoadTimeout is called when a GetOrLoad caller stops waiting for the
	// loader because its timeout (WithTimeout) or its fallback delay
	// (WithFallbackAfter) elapsed, whether it then falls back or fails with
	// ErrLoadTimeout.
	LoadTimeout func(ctx context.Context, key string)

	// StaleIfError is called for each GetOrLoad caller that receives the
	// expired value in place of the loader's result, under WithStaleIfError:
	// because the loader failed, or because its fallback delay
	// (WithFallbackAfter) elapsed, after LoadTimeout.
	StaleIfError func(ctx context.Context, key string)
}

// WithEvents makes the cache report what happens to its keys to events.
// Unless WithSyncEvents is set, each function runs on its own goroutine, so
// the call that caused the event does not wait for it. A function that panics
// is stopped and its panic discarded.
func WithEvents(events Events) Option {
	return func(cfg *config) { cfg.emit.events = events }
}

// WithSyncEvents makes event handlers run on the goroutine of the call that
// caused the event, before that call returns, so events of one call arrive in
// order. A slow handler then slows down that call.
func WithSyncEvents() Option {
	return func(cfg *config) { cfg.emit.syncEvents = true }
}

// emitter calls the event handlers. It knows how a handler is run (on which
// goroutine, with which context, shielded from its panics) and nothing about
// the cache: which event to report, and when, is decided by its caller.
type emitter struct {
	events     Events
	syncEvents bool

	// onEventDone, if set, is called after an event handler call has
	// returned. Only tests set it.
	onEventDone func()
}

// notify reports an event about key to handler, if set.
func (em *emitter) notify(handler func(context.Context, string), ctx context.Context, key string) {
	if handler == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	em.dispatch(func() { handler(ctx, key) })
}

// notifyError reports an event about key and err to handler, if set.
func (em *emitter) notifyError(handler func(context.Context, string, error), ctx context.Context, key string, err error) {
	if handler == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	em.dispatch(func() { handler(ctx, key, err) })
}

// dispatch runs call, a handler bound to its arguments, on its own goroutine,
// or on the caller's under WithSyncEvents. The handler can run after the
// caller has returned, which is why it gets the caller's values but not its
// cancellation.
func (em *emitter) dispatch(call func()) {
	if em.syncEvents {
		callSafely(call)
		return
	}
	go func() {
		callSafely(call)
		if em.onEventDone != nil {
			em.onEventDone()
		}
	}()
}

// callSafely runs call and swallows its panic: a bug in a handler must not
// break the call that caused the event, nor crash the program, which an
// unrecovered panic on any goroutine does.
func callSafely(call func()) {
	defer func() { _ = recover() }()
	call()
}
