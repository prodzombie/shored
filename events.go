package shored

import (
	"context"
	"fmt"
)

// Events holds the functions the cache calls when things happen to its keys,
// for logging and debugging. A nil function is not called. Each one receives
// the values of the context of the call that caused the event, but not its
// cancellation, and the key the event is about.
type Events struct {
	// L2Error reports a failed L2 get, set or delete, including JSON
	// encoding and decoding. The error wraps its cause. Local operations
	// continue as if the second level were unavailable.
	L2Error func(ctx context.Context, key string, err error)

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

	// LoadLifetimeExpired is called once when the shared load's lifetime
	// expires, even if all callers have left. It receives the context values
	// of the caller that started the load.
	LoadLifetimeExpired func(ctx context.Context, key string)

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

// emitter calls the event handlers. It has one method per thing that can
// happen to a key, and knows which handler that is for and how a handler is
// run: on which goroutine, with which context, shielded from its panics.
// When something happened is decided by its caller.
type emitter struct {
	events     Events
	syncEvents bool
	hold       func()
	release    func()

	// onEventDone, if set, is called after an event handler call has
	// returned. Only tests set it.
	onEventDone func()
}

func (em *emitter) hit(ctx context.Context, key string)     { em.notify(em.events.Hit, ctx, key) }
func (em *emitter) miss(ctx context.Context, key string)    { em.notify(em.events.Miss, ctx, key) }
func (em *emitter) set(ctx context.Context, key string)     { em.notify(em.events.Set, ctx, key) }
func (em *emitter) delete(ctx context.Context, key string)  { em.notify(em.events.Delete, ctx, key) }
func (em *emitter) expire(ctx context.Context, key string)  { em.notify(em.events.Expire, ctx, key) }
func (em *emitter) refresh(ctx context.Context, key string) { em.notify(em.events.Refresh, ctx, key) }

func (em *emitter) loadTimeout(ctx context.Context, key string) {
	em.notify(em.events.LoadTimeout, ctx, key)
}

func (em *emitter) staleIfError(ctx context.Context, key string) {
	em.notify(em.events.StaleIfError, ctx, key)
}

func (em *emitter) l2Error(ctx context.Context, key, op string, err error) {
	if err != nil && em.events.L2Error != nil {
		em.notifyError(em.events.L2Error, ctx, key, fmt.Errorf("shored: L2 %s: %w", op, err))
	}
}

// loadSuccess reports that a loader returned a value. background is true
// when no caller was waiting for it any more.
func (em *emitter) loadSuccess(ctx context.Context, key string, background bool) {
	if background {
		em.notify(em.events.BackgroundLoadSuccess, ctx, key)
		return
	}
	em.notify(em.events.LoadSuccess, ctx, key)
}

// loadError reports that a loader failed with err. background is true when
// no caller was waiting for it any more.
func (em *emitter) loadError(ctx context.Context, key string, err error, background bool) {
	if background {
		em.notifyError(em.events.BackgroundLoadError, ctx, key, err)
		return
	}
	em.notifyError(em.events.LoadError, ctx, key, err)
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
	em.hold()
	go func() {
		defer em.release()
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
