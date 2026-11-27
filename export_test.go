package shored

// WithOnJoin makes the cache call fn whenever a GetOrLoad call attaches to a
// loader run that another call already started.
func WithOnJoin(fn func()) Option {
	return func(cfg *config) { cfg.onJoin = fn }
}

// WithRand makes the cache draw its random numbers in [0, 1) from fn.
func WithRand(fn func() float64) Option {
	return func(cfg *config) { cfg.rand = fn }
}

// WithOnFinish makes the cache call fn whenever a loader run has finished,
// after its result was stored or discarded.
func WithOnFinish(fn func()) Option {
	return func(cfg *config) { cfg.onFinish = fn }
}

// WithOnEventDone makes the cache call fn whenever an event handler call has
// returned.
func WithOnEventDone(fn func()) Option {
	return func(cfg *config) { cfg.emit.onEventDone = fn }
}
