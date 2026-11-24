# shored

## Roadmap

- [x] Store and read typed values with a time-to-live, using a replaceable clock
- [x] `GetOrSet` with stampede protection: concurrent misses share one factory run that keeps going when callers give up
- [x] Fail-safe
- [ ] Soft and hard factory timeouts, with background completion
- [ ] Option to cancel a timed-out factory instead of letting it finish in the background
- [ ] Eager refresh
- [ ] Negative caching and jitter
- [ ] Event hooks, and `Close` that waits for background work
- [ ] Bounded capacity with eviction, and benchmarks
- [ ] Distributed second level (L2)
