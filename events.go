package shored

import "context"

// Events holds the functions the cache calls when things happen to its keys,
// for logging and debugging. A nil function is not called. Each one receives
// the context of the call that caused the event and the key it is about.
type Events struct {
	// Hit is called when Get finds a value.
	Hit func(ctx context.Context, key string)

	// Miss is called when Get finds no value, or only an expired one.
	Miss func(ctx context.Context, key string)
}

// WithEvents makes the cache report what happens to its keys to events.
// Each function runs on its own goroutine, so the call that caused the event
// does not wait for it.
func WithEvents(events Events) Option {
	return func(cfg *config) { cfg.events = events }
}

// notify starts handler, if set, without waiting for it.
func notify(handler func(context.Context, string), ctx context.Context, key string) {
	if handler != nil {
		go handler(ctx, key)
	}
}
