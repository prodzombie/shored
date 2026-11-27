package shored

import (
	"context"
	"sync"
	"time"
)

// result is what a run gives the callers waiting for it. It is written once:
// value and err are written before done is closed and only read after, so
// they need no lock.
type result[V any] struct {
	done  chan struct{}
	value V
	err   error

	// released guards closing done: both the loader finishing and the run's
	// lifetime ending try to release the result, and only the first one
	// counts.
	released sync.Once
}

// release records the value and error every waiting caller receives, and
// wakes them. Only the first call has an effect.
func (r *result[V]) release(v V, err error) {
	r.released.Do(func() {
		r.value, r.err = v, err
		close(r.done)
	})
}

// run is one loader call in progress for a key. Callers that miss on the
// same key while it runs wait for its result instead of calling their own
// loader.
type run[V any] struct {
	// result is embedded: r.done, r.value, r.err and r.release are its own.
	result[V]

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

	// lifetime, if set, ends r when it fires. It is created before the
	// loader starts and stopped by finish before r is released, so no
	// caller sees it still pending once it has its answer.
	lifetime Timer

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
}

// newRun returns a run for key that is ready to be registered, and the
// context its loader will receive.
//
// That context keeps the caller's values but not its cancellation, so that a
// caller giving up does not stop the loader: its result is still cached for
// the next caller. Only the run itself cancels it: when its lifetime ends, or
// when its callers all stop waiting under WithCancelWhenAbandoned.
func newRun[V any](ctx context.Context, key string, cfg callConfig) (*run[V], context.Context) {
	loaderCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &run[V]{result: result[V]{done: make(chan struct{})}, key: key, cancel: cancel, cfg: cfg}
	return r, loaderCtx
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
	e := r.stale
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
	e := r.stale
	e.eagerAt = time.Time{}
	return e, true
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
