package shored

import (
	"context"
	"time"
)

// loadResult is either the loader's response or the run's timeout result.
type loadResult[V any] struct {
	value             V
	err               error
	duration          time.Duration
	loaded            bool      // The source loader ran, even if it failed or panicked.
	prepared          *entry[V] // The entry read from or offered to L2, with its original deadlines.
	conflict          bool      // L2 rejected a write based on an obsolete version.
	readErr, writeErr error     // Report store errors after releasing waiters.
}

// run is one loader call in progress for a key. Callers that miss on the
// same key while it runs wait for its result instead of calling their own
// loader.
type run[V any] struct {
	// The coordinator writes the chosen result before closing done. Waiters
	// read it only after done closes, so they need no lock.
	result loadResult[V]
	done   chan struct{}

	// key is the key r loads. A run is for one key from start to end, so
	// whoever holds r knows the key.
	key string

	// stale is the expired entry found when the run started, if any. It is
	// the fallback used by stale-if-error when the loader fails.
	stale    entry[V]
	hasStale bool

	// reg belongs to the table, and is only touched under its lock: outside
	// table.go nothing reads or writes r.reg.
	reg registration

	// cancel cancels the loader's context. It is set before r is registered,
	// so every caller sees it.
	cancel context.CancelFunc

	// cfg is the configuration of the caller that started r: the run belongs
	// to that caller, so cfg decides what r stores, how long it can last and
	// whether the last caller to stop waiting cancels it. Like stale and
	// eager, it is not changed once r is registered, so it is read without
	// the table's lock.
	cfg callConfig

	// eager is set, before r is registered, when a hit started r to refresh
	// stale, a value that was still fresh.
	eager bool

	// pending is the peer refresh already reading this key when the
	// first caller arrived. Only its absence requires a new lookup.
	pending *syncRead[V]
}

// newRun returns a run for key that is ready to be registered, and the
// context its loader will receive.
//
// That context keeps the caller's values but not its cancellation, so that a
// caller giving up does not stop the loader: its result is still cached for
// the next caller. It is cancelled when shutdown begins, when its lifetime
// ends, or when all callers stop waiting under WithCancelWhenAbandoned.
func newRun[V any](ctx context.Context, key string, cfg callConfig) (*run[V], context.Context) {
	loaderCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &run[V]{done: make(chan struct{}), key: key, cancel: cancel, cfg: cfg}
	return r, loaderCtx
}

func (r *run[V]) release(result loadResult[V]) {
	r.result = result
	close(r.done)
}

// asLoadOver sets r up, before it is registered, as the load a miss starts.
// e is the expired entry found for the key, if found is true: r can fall
// back on it.
func (r *run[V]) asLoadOver(e entry[V], found bool) {
	r.stale, r.hasStale = e, found
}

// asRefreshOf sets r up, before it is registered, as the eager refresh a hit
// starts for e, a value that is still fresh.
func (r *run[V]) asRefreshOf(e entry[V]) {
	r.stale, r.hasStale = e, true
	r.eager = true
	// Nobody waits for an eager refresh, so it always completes in the
	// background, even if callers that join it later leave.
	r.cfg.cancelWhenAbandoned = false
}

// hasFallback reports whether, at time now and under cfg, r's stale value can
// stand in for the loader's result.
func (r *run[V]) hasFallback(now time.Time, cfg callConfig) bool {
	return cfg.staleIfError && r.hasStale && r.stale.isKept(now)
}

// fallback returns the entry to store and serve in place of the loader's
// result, and reports whether there is one. It is r's stale entry, fresh
// again for the retry-after duration so a failing or slow source is not called
// on every request. Its max age is kept and caps the retry-after window:
// falling back never serves the value past it.
func (r *run[V]) fallback(now time.Time, cfg callConfig) (entry[V], bool) {
	if !r.hasFallback(now, cfg) {
		return entry[V]{}, false
	}
	e := r.stale.withoutRefresh()
	e.expiresAt = now.Add(cfg.staleRetryAfter)
	if e.expiresAt.After(e.keepUntil) {
		e.expiresAt = e.keepUntil
	}
	return e, true
}

// failedEager returns the entry to store when r fails at time now, if r is an
// eager refresh: the value it refreshed, kept as it was but no longer due, so
// a failing or hanging source is not called again on every hit. It reports
// false when r is not eager or the value has expired: r then fails like any
// other run.
func (r *run[V]) failedEager(now time.Time) (entry[V], bool) {
	if !r.eager || !r.stale.isFresh(now) {
		return entry[V]{}, false
	}
	return r.stale.withoutRefresh(), true
}

// failureEntry returns the entry to store when r fails at time now, and
// reports whether there is one. An eager refresh keeps the value it was
// refreshing; any other run stores the stale fallback its starting caller
// asked for. Every way a run can fail goes through here, so they all store
// the same thing.
func (r *run[V]) failureEntry(now time.Time) (entry[V], bool) {
	if e, ok := r.failedEager(now); ok {
		return e, true
	}
	return r.fallback(now, r.cfg)
}
