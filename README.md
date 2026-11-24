# shored

## Roadmap

- [x] Store and read typed values with a time-to-live, using a replaceable clock
- [x] `GetOrSet` with stampede protection: concurrent misses share one factory run that keeps going when callers give up
- [x] Fail-safe
- [x] Soft and hard factory timeouts, with background completion
- [ ] Option to cancel a timed-out factory instead of letting it finish in the background
- [ ] Limit how long a factory run can block its key
- [x] Keep `Set`, `Delete` and `Expire` made during a factory run from being overwritten by it
- [ ] Pin edge cases of per-call options
- [ ] Eager refresh
- [ ] Negative caching and jitter
- [ ] Event hooks, and `Close` that waits for background work
- [ ] Bounded capacity with eviction, and benchmarks
- [ ] Distributed second level (L2)
