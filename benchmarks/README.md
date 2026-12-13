# Cache concurrency experiments

[Results](results.md) · [Raw samples](samples.txt) · [Host and revision](host.txt)

These experiments live in test files. The cache keeps its synchronous
eviction policy and its existing lifecycle. The experiments add no public
options.

## Reproducing the measurements

Run from the module root with Go 1.24 or newer and Python 3.10 or newer.
The collection command builds one test binary, runs one checked benchmark
per process and writes results to standard output. Each line starts with
the block number followed by the original Go result. Keep the samples
in this order for the report.

```sh
python3 -B -m unittest discover -s benchmarks
python3 -B benchmarks/compare.py collect > samples.txt
python3 -B benchmarks/compare.py report < samples.txt > results.md
```

To verify the checked-in report without rerunning the measurements, use
`python3 -B benchmarks/compare.py report < benchmarks/samples.txt | cmp - benchmarks/results.md`.
Use the race detector separately for correctness checks.

## Reading the results

Each of 12 blocks contains all 52 configurations. Within each group, every
variant appears in every position equally often. Each pair runs in each order
six times. The control is the first variant in each table for a given Go
CPU count. A sample runs the same iteration count as its control.

For each block, divide the candidate's time per operation by its control's
time. The summary gives the median of those ratios and the third and tenth
ordered ratios. With independent pairs from a continuous distribution,
the interval covers the population median with about 96.1% probability.
This follows from the two binomial tails for zero, one or two of 12
observations on either side of the median. These are individual intervals
without a correction for multiple comparisons.

The threshold set before collection was a median time change of at least
10% and an interval excluding 1.00. Values in the tables are rounded.
The other columns are medians, so dividing the two displayed times can
give a different number. Check load concurrency, missed updates, hit
counts and allocations independently of time.

The run took 152 seconds on a shared two-CPU Linux VM. Its account quota
was 150 ms per 100 ms period, or 1.5 CPUs across all work in the group.
The group was throttled in 485 of 1,521 periods. The counters include
other activity. Power settings were unavailable. Variability and
correlated delays can widen the intervals or weaken their interpretation.
These measurements characterize this host and these workloads.

## Workload boundaries

| Group | One timed operation | Iterations per sample |
| --- | --- | --- |
| Load | Finish eight distinct keys with one millisecond of simulated source latency each. Verify each result and load count. | 64 |
| ReadLocks | Route and read a key from a table with 16,384 preloaded entries across all shards. Check the value and deadline. | 1,500,000 |
| PolicyReads | Read a resident from a full 16,384-entry table. Time worker startup and drain once per sample. | 1,000,000 |
| PolicyReplay | Run 384 sequential requests starting with 32 empty slots. Time worker startup and drain on every replay. | 1,000 |

Hot repeatedly reads one key. Disjoint partitions keys into contiguous
ranges, one per worker. Policies use the actual table, recency list,
frequency sketch and admission path. The replays install a known value
immediately on a miss, check the capacity at every insertion and verify
every hit. They exclude loader goroutines and source latency. A replay
has one producer even with two Go CPUs. The worker may run in parallel.

The first policy row uses synchronous maintenance. Single sends one
record per update to a worker. Batch applies 32 records per lock
acquisition. Drop does the same but discards a record when the channel
is full. All three asynchronous variants have a 32-record channel.
A batch counts one acquisition of the policy write lock for processing
accesses. Every accepted update is accounted for before timing ends.

## Buffered policy maintenance

The worker receives a key and the identity of the resident seen by the
reader. It records frequency for both hits and misses. It updates recency
only if the same resident still occupies that key. Otherwise a delayed
miss or a hit before eviction could move a new resident to the front.
Overwriting an existing resident in place keeps its identity. The
experiment does not impose a total order on writes and delayed reads.

The channel holds 32 records and the worker can hold a further 32. A full
blocking queue stalls producers after they release the table read lock,
so the worker can still acquire the write lock. An incomplete batch can
wait indefinitely at low traffic until the next access or shutdown.
Capacity and victim selection stay synchronous. An insertion can see
old policy state even when every record eventually arrives.

### Resident hits

Across the four hot and disjoint read configurations, the one-record
worker took 2.35–2.61 times the synchronous time. Processing batches of
32 reduced that range to 1.41–1.55 times. Batch took one policy write
lock per 32 requests. Both workers still paid for a channel handoff and
for the lookup under a shared lock. Neither discarded updates.

Drop skipped a median 99.94% to 99.98% of resident updates. At one Go CPU
its time ratios were 0.84 on the hot key and 0.77 on disjoint reads.
Both two-CPU intervals included parity. The faster samples completed
less policy work. Zero reported bytes per read rounds down one-time
allocations shared over a million operations.

### Hit rate under scans

Each round cycles four times over 16 hot keys and then scans 32 new keys.
Reuse repeats the same hot set in all four rounds. Shifting replaces it
every round. All comparisons below use 32 slots and 384 requests.

- Reuse gave 240 hits for every variant at both CPU settings. Batch took
  the policy lock 12 times per replay, compared with 384 for Sync.
  At two CPUs it took 1.65 times as long, with an interval of 1.40–1.66.
  At one CPU the median ratio of 1.09 fell below the 10% threshold.
- Shifting gave about 48 hits with Sync and Drop, compared with about
  50 for Single and Batch. Delay changed some admission decisions. This
  small hit difference does not establish a general advantage. With two
  CPUs, Batch took 1.45 times the synchronous time, interval 1.38–1.68.
- Median allocations on the two-CPU Reuse replay were 114 for Sync and
  93 for Batch. Bytes per replay were about 22.1 and 22.7 kB respectively.
  The replay includes differing victim and admission decisions as well
  as queue and worker costs.

The equal Reuse hit counts hide a sensitivity to request order.
[`TestPausedPolicyReplay`](../policy_replay_test.go) holds the worker until
the trace ends. In a separate run it moves the final scan to the front,
keeping the same 384 requests. In both runs the channel accepts 32
updates and discards 352. With no processed counts during admission,
all comparisons tie and existing residents win. Starting with the hot
set gives 240 hits. Starting with the scan gives zero. This controlled
schedule illustrates a failure mode outside the measured timing samples.

## Go concurrency patterns

### Semaphore around the source

Eight distinct keys normally allow eight concurrent source calls. The
[test semaphore](../benchmark_load_test.go) has two slots. Only a source
loader acquires a slot. Callers sharing the same load use no extra slots.
A queued loader can leave on context cancellation.

The measured peak fell from eight to two. At two Go CPUs the group took
4.998 ms with the limit and 1.368 ms without it. The paired ratio was
3.67, interval 3.54–3.74. One Go CPU gave a ratio of 3.87, interval
3.69–4.00. Two slots turn eight equal sleeps into roughly four waves.
Each slot bounds active work but leaves the queue of distinct keys
unbounded. The benchmark models waiting for I/O. It cannot say how an
overloaded real source would respond to a concurrency limit.

### Partitioning table locks

[ReadLocks](../benchmark_shards_test.go) routes requests with the same
hash in both variants. Each partition has its own table lock. A test
holds one partition's write lock while another completes a lookup.

With two Go CPUs reading disjoint ranges, 16 tables took 0.72 times the
time of one table, interval 0.42–0.99. That was the only lock comparison
to clear the threshold, with a wide interval. Wrapping the lookup in
Shored's shared admission and release operations gave 1.01, interval
0.71–1.19. Every request still touches the same lifecycle mutex twice.
The results give no clear evidence of an end-to-end gain. A hot key
routes every worker to the same partition. The test excludes policy
updates, which would add a separate decision about coordinating a
global capacity limit across partitions.

### Fan-in, batching and structured concurrency

The [policy experiment](../benchmark_policy_test.go) has one owner for
the worker and channel. Producers take a read lock, copy the access
record, release the lock and then send. The worker applies each batch
under the table write lock. Handing off the work reduces contention on
that lock only if the channel and scheduling costs leave enough room for
a gain. The [measured policy costs](#buffered-policy-maintenance) include
the final drain so unfinished work cannot improve the reported time.

The owner joins producers before closing the channel. The worker applies
the remaining partial batch, then signals completion. The drain test
checks 65 records from four concurrent producers and one final read.
Closing early could lose accepted updates or cause a send on a closed
channel. Waiting on the worker before closing its input could hang.

The public cache already separates shutdown initiation (`Close`) from
completion (`Done`). Its [shutdown checks](../close_test.go) cover loaders,
admitted calls and event handlers. A long-lived maintenance worker would
also have to drain after producers stop and before `Done` closes. Here,
structured concurrency is evaluated through ownership and termination
tests. The timings measure the whole worker protocol, so they cannot
isolate the cost of the join.

## Sharing cold Redis reads

[Raw Redis samples and environment](redis-get.txt) · [Benchmark](../l2redis/benchmark_test.go)

One operation starts with a new, empty L1 and a populated Redis key.
It ends when all callers have checked the value. The benchmark excludes
cache creation, goroutine setup, Pub/Sub, server startup and shutdown.
The two binaries use the same test and adapter. The control restores
`cache.go`, `table.go`, `backplane.go` and `l2.go` from the revision at
the top of the samples with a Go build overlay. Each of 12 blocks
alternates which binary runs first at each CPU setting. Each sample
contains 200 groups. Reproduce the current implementation with

```sh
REDIS_SERVER=/path/to/redis-server go test -run='^$' -bench='^BenchmarkRedisColdGet$' -benchtime=200x -cpu=1,2 -benchmem ./l2redis
```

| Callers | Go CPUs | Reads per group, control → shared | Group µs, control → shared | Paired time ratio [3rd, 10th] | Allocations per group, control → shared |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 1 → 1 | 58 → 77 | 1.24 [0.98, 1.72] | 16 → 22 |
| 1 | 2 | 1 → 1 | 74 → 139 | 2.04 [1.21, 3.65] | 16 → 22 |
| 64 | 1 | 29.2 → 1 | 1,725 → 294 | 0.17 [0.10, 0.23] | 361.5 → 22 |
| 64 | 2 | 55.2 → 1 | 2,652 → 377 | 0.14 [0.09, 0.18] | 681.5 → 23 |

The medians count calls to the Redis adapter. Some control callers
already hit L1 by the time they ran. With sharing, every group did one
lookup. A lone caller paid six extra allocations and about 520 extra
bytes for coordinating a cancelable read. The burst used fewer reads,
allocations and elapsed microseconds at both CPU settings.

These timings include local Unix socket I/O. The CPU quota group was
throttled in 206 of 207 periods during collection. Scheduling can change
both the time and the number of callers that reach L2 together. The
ratios describe this burst on this host. They give little information
about a remote service or a steady stream of distinct misses.

## Limiting backplane refreshes

[Raw samples and environment](backplane.txt) · [Benchmark](../benchmark_backplane_test.go)

The cache receives 256 Set messages for distinct resident keys. The
in-memory store holds refresh replies until the listener processes the
last update. Callers then read every sixteenth key, starting at key zero,
or read all 256 in order. The timer includes notification delivery,
demand, shutdown and the final drain. Setup and seeding are outside it.
Each iteration checks the new values and both kinds of read counts.

The control has 256 slots so the entire burst can start. The other
settings use the default limit of 16 or disable background reads. Each
of 12 blocks used 100 bursts per configuration, running the six
permutations of the three limits twice at each CPU setting and revisit
count. The time columns give the median microseconds per burst. The
paired ratios compare each limit to 256 at the same CPU setting and
show the third and tenth ordered ratios in brackets.

| Revisited | Limit | Background + demand reads | 1 CPU µs | 1 CPU ratio | 2 CPUs µs | 2 CPUs ratio | Allocations on 2 CPUs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 256 | 256 + 0 | 970 | 1.00 | 927 | 1.00 | 1,069.5 |
| 16 | 16 | 16 + 15 | 246 | 0.25 [0.24, 0.29] | 335 | 0.34 [0.28, 0.40] | 178 |
| 16 | 0 | 0 + 16 | 174 | 0.18 [0.15, 0.21] | 212 | 0.22 [0.17, 0.24] | 114 |
| 256 | 256 | 256 + 0 | 1,004 | 1.00 | 1,110 | 1.00 | 1,069.5 |
| 256 | 16 | 16 + 240 | 1,033 | 1.05 [0.95, 1.24] | 1,253 | 1.15 [0.97, 1.34] | 1,753 |
| 256 | 0 | 0 + 256 | 1,113 | 1.05 [0.97, 1.43] | 1,122 | 1.12 [0.89, 1.30] | 1,794 |

With sparse reuse, only one of the first 16 refreshed keys is requested.
The default avoids 225 reads per burst compared with refreshing all
keys. Waiting entirely for demand saves a further 15. When every key
is requested, all limits do 256 reads. Limiting background work shifts
more reads onto the request path and increases allocations. The time
intervals for full reuse all include parity.

This model fixes the order of updates and holds back the first replies.
An actual store can free slots mid-burst. Network latency, connection
pool contention and the order in which keys are requested will affect
the trade-off. The shared CPU group was throttled in 49 of 242 periods.
Replay the workloads with

```sh
make bench BENCH='^BenchmarkBackplaneBurst$' TIME=100x CPU=1,2
```
