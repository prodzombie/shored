# shored

## Roadmap

- [x] Store and read typed values with a time-to-live, using a replaceable clock
- [x] `GetOrSet` with stampede protection: concurrent misses share one factory run that keeps going when callers give up
- [x] Fail-safe
- [x] Soft and hard factory timeouts, with background completion
- [x] Option to cancel a timed-out factory instead of letting it finish in the background
- [x] Limit how long a factory run can block its key
- [x] Keep `Set`, `Delete` and `Expire` made during a factory run from being overwritten by it
- [x] Pin edge cases of per-call options
- [x] Eager refresh
- [x] Go-idiomatic names
  - `Factory` -> `Loader`
  - `GetOrSet` -> `GetOrLoad`
  - `ErrFactoryTimeout` -> `ErrLoadTimeout`
  - `WithDuration` -> `WithTTL`
  - `WithDefaultDuration` -> `WithDefaultTTL`
  - `WithFailSafe` -> `WithStaleIfError` RFC 5861
  - `WithSoftTimeout` -> `WithFallbackAfter`
  - `WithHardTimeout` -> `WithTimeout`
  - `WithoutBackgroundCompletion` -> `WithCancelWhenAbandoned`
  - `EntryOption` -> `CallOption`
  - `WithEagerRefresh` -> `WithRefreshAfter`
  - `WithRunLifetime` -> `WithLoadLifetime`
  - `WithDefaultRunLifetime` -> `WithDefaultLoadLifetime`
- [x] TTL jitter
- [x] Event hooks
- [x] Unify loader completion and lifetime expiration with a channel-based run coordinator
- [x] Report the end of a load's lifetime in events
- [x] `Close` initiates shutdown; `Done` signals when background work has finished
- [x] Establish baseline benchmarks for cache reads, writes and concurrent loads
- [x] [Evaluate Go concurrency patterns](benchmarks/README.md#go-concurrency-patterns)
  - Semaphore — bound concurrent loads across keys.
  - Fan-in and batching — aggregate access events for policy updates.
  - Structured concurrency — manage background goroutine lifecycles.
  - Lock sharding — reduce contention across independent keys.
- [x] Bounded capacity with eviction and frequency-based admission (TinyLFU)
- [x] [Evaluate buffered access recording and asynchronous eviction-policy maintenance](benchmarks/README.md#buffered-policy-maintenance)
- [x] Benchmark synchronous versus asynchronous eviction-policy maintenance
- [x] Distributed second level (L2)
- [x] Probabilistic early refresh
- [x] Cache-wide default TTL jitter

## Bounding local storage

`shored.New[int](shored.WithCapacity(1024))` holds at most 1,024 local
entries, including stale fallbacks. The limit counts keys. It does not
bound bytes, active loads or values still held by callers. Omitting the
option or passing a non-positive limit keeps the cache unbounded.

Writes to an existing key replace it. A new key uses a free slot or
reclaims the earliest expired entry. If every slot is fresh, the least
recently used entry is the eviction candidate.

- `Set` always stores the new value.
- A new load wins only if its estimated request count is higher than
  the candidate's. A rejected load still returns its result to waiters
  and reports load success. It emits no local `Set` event.

The [TinyLFU](https://arxiv.org/abs/1512.00727) admission policy counts
each `Get` and `GetOrLoad` once, including misses. Four rows of byte
counters give an approximate frequency. The cache periodically halves
them so old traffic loses influence. Hash collisions can affect admission.
Lookups always compare the full key. Maintenance is synchronous, so a
write and its eviction become visible together.

## Spreading expiration

Pass `shored.WithDefaultTTLJitter(0.2)` to `New` to shorten each stored
TTL by up to 20%. A ten-minute TTL then lasts between eight and ten
minutes. `Set` and `GetOrLoad` both accept `shored.WithTTLJitter(0)` to
keep the full TTL for that write. Other per-call fractions replace the
default. Jitter is off unless configured.

## Refreshing before expiry

Pass `shored.WithProbabilisticRefresh(1)` on each `GetOrLoad` to use
[XFetch](https://cseweb.ucsd.edu/~avattani/papers/cache_stampede.pdf).
A successful load records its duration. A fresh hit returns immediately
and starts a background refresh with probability
`exp(-remainingTTL / (beta * loadDuration))`. With beta 1 and a
one-second load, the chance rises from about 5% with three seconds left
to 37% with one second left. Jitter shortens the deadline first.

Only one refresh can run for the key at a time. Its own options determine
how the replacement refreshes. `WithRefreshAfter` can independently trigger
the same refresh. A failed refresh leaves further attempts disabled on
the retained value. Plain `Get` never starts a refresh. Explicit `Set`,
instantaneous loads and invalid scales do not enable XFetch.

## Sharing values between caches

`shored.WithL2(store)` adds a best-effort shared cache to local storage.
Fresh reads stay local. Concurrent `Get` calls missing the same key
[share one L2 lookup](benchmarks/README.md#sharing-cold-redis-reads)
within a cache. A hit keeps the writer's absolute deadline. A miss
leaves the next caller free to retry.

Use the [Redis adapter](l2redis/README.md) for
conditional loader writes and selective refresh through Pub/Sub.
Each received peer write marks a resident key stale immediately.
By default, up to 16 background reads per cache fetch replacements.
When the limit is reached, the next request fetches the value.
Use `shored.WithBackplaneRefreshLimit(0)` to leave all such reads to
demand, or pass a positive number to change the limit.
Notifications may be lost, so a peer can retain a value until expiry.

Custom stores implement `L2Store` with JSON values and absolute timestamps.
`VersionedL2Store` adds atomic compare-and-set for loads. `L2Backplane`
adds peer notifications. `Events.L2Error` reports failures while local
operations continue. Call `Close` and wait for `Done` before releasing
the store.

## Benchmarks

Run `make bench` from the repository root. It runs each benchmark for one
second with one CPU, reports allocations and skips unit tests. For a smoke
check, run `make bench BENCH='^BenchmarkGetHit$' TIME=100x`. Set `CPU=1,4`
to exercise both GOMAXPROCS settings. The unsuffixed result uses one CPU,
and `-4` uses four. `COUNT` controls samples per invocation and defaults to one.

| Benchmark | One timed operation and path checks |
|---|---|
| GetHit, GetOrLoadHit, SetStored | Cycle through 16,384 preloaded keys with a one-hour TTL. Get checks for a hit. GetOrLoad checks the stored index with a loader that returns an invalid value. Set replaces an existing key and checks for errors. |
| The three Parallel variants | Each worker cycles through the same key sequence from index zero. Preload finishes before the timer resets. Wall time divided by total operations measures throughput across workers. |
| GetHitDisjoint | Each worker cycles through its own contiguous slice of the preloaded keys and checks each value. The workers metric records GOMAXPROCS. Compare one and several CPUs when evaluating lock sharding. |
| LoadShared | Eight goroutines request one absent key. A join hook releases the loader when seven other callers attach. One operation includes group launch, coordination and completion. Every caller checks the value and the fixture checks the load and join counts. |
| LoadDistinct | Eight goroutines request eight absent keys. Each loader sleeps for one millisecond to simulate waiting on I/O. Each key must load once and return its own value. Compare group time with the mean of each group's peak active loaders when evaluating a concurrency limit. |
| LoadLimited | The same eight distinct loads share two semaphore slots at the source. |
| [BackplaneBurst](benchmarks/README.md#limiting-backplane-refreshes) | Update 256 resident keys while holding refresh replies. Revisit 16 or all 256 keys and check the number of background and demand reads. |
| ReadLocks | One or sixteen tables serve hot and disjoint reads, with and without a shared cache lifecycle lock. |
| ReuseScan | An empty cache receives four rounds. Each round cycles through hot-0 to hot-15 four times, then scans 32 new keys in order. One operation replays all 384 requests. The unbounded cache has 144 distinct keys, 144 loads and 240 hits. |
| PolicyReads | A full 16,384-entry table serves hot or disjoint reads. Compare synchronous access recording with three worker variants. |
| PolicyReplay | A 32-entry table replays the reuse scan and a version with different hot keys each round. Check values, capacity, hits and discarded updates. |

Load groups and ReuseScan get a fresh cache, with creation and shutdown
outside the timer. The policy variants include worker startup and drain.
See the [comparison method](benchmarks/README.md), [paired measurements](benchmarks/results.md)
and [raw samples](benchmarks/samples.txt) for timings, allocations,
hit counts and the limits of the synthetic workloads.

### Comparing revisions

Install benchstat (`go install golang.org/x/perf/cmd/benchstat@latest`) and
put it on PATH. Prepare separate baseline and candidate checkouts with identical
benchmark code and flags. Before collecting samples, choose the workloads,
CPU settings, sample count and the size of change that would matter. Use the
same Go version on the same otherwise idle machine, with stable power settings
and profiling and race instrumentation disabled.

For example, point BASELINE and CANDIDATE at those checkout directories.
Run this in a fresh results directory using a POSIX shell. It alternates
revisions for ten samples per workload and CPU setting on each side.

```sh
set -e
for sample in 1 2 3 4 5 6 7 8 9 10; do
    (cd "$BASELINE" && make bench CPU=1,4 TIME=1s) >> before.txt
    (cd "$CANDIDATE" && make bench CPU=1,4 TIME=1s) >> after.txt
done
make -f "$CANDIDATE/Makefile" bench-compare BASE=before.txt NEW=after.txt
```

Keep both raw files with the exact commands, checkout commit IDs, workload
parameters, power settings, OS, architecture and CPU model. Record
`go version` and `go version -m "$(command -v benchstat)"` so another
contributor can recreate the toolchain.

For each workload and CPU setting, read the median time per operation,
bytes per operation and allocations per operation. Report the median,
percentage change and uncertainty for the metric driving the decision.
A tilde means the samples did not establish a difference at benchstat's
configured significance level. Investigate wide intervals and machine load
before rerunning. For example, a shorter group time may justify more active
loaders only if the backing service can support the measured concurrency.
