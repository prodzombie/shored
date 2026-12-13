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
