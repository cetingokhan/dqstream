# Benchmarks

How much load `dqstream` sustains, how late its results are, what it costs, and whether the
results stay right under load. **Measured on 2026-12-19, at commit
[`5a174ee`](https://github.com/cetingokhan/dqstream/commit/5a174ee), on one machine.** Every
window of every run below was checked: its result had to arrive once, with the `null_ratio` that
the generator sent; a run with a wrong or missing result is not reported.

The measurement has two sets. In the first, every field has one check, `null_ratio`. In the
second, every field has the four checks `null_ratio`, `duplicate_ratio`, `text_pattern` and
`numeric_statistics`, each on the fields it reads. Each table says which set it shows; the sets are
compared in [More checks](#more-checks).

## The papers behind the method

- **[K]** J. Karimov, T. Rabl, A. Katsifodimos, R. Samarev, H. Heiskanen and V. Markl,
  [*Benchmarking Distributed Stream Data Processing Systems*](https://arxiv.org/abs/1802.08496),
  ICDE 2018. From it: a driver kept apart from the system under test; event-time latency of a
  windowed result (definition 3); sustainable throughput (definition 5); leaving out the first 25%
  of a run; and the ideas of experiments 1, 3, 4, 5, 7 and 8.
- **[S]** V. Papastergios and A. Gounaris,
  [*Stream DaQ: Stream-First Data Quality Monitoring*](https://arxiv.org/abs/2506.06147), 2025.
  From it: the data quality side, the catalogue of checks DQStream is compared with, and the
  scaling experiment (section 5.1), which is [not part of this measurement](#what-is-not-measured).

The method is theirs; the workload is ours. **No figure here is comparable with a figure in either
paper:** the systems, the queries and the hardware differ. How we follow the papers and where we
differ is in the [benchmarking design](design/benchmarking.md).

## At a glance

| Question | `null_ratio` on each field | Four checks on each field |
|---|---|---|
| Latency at 100,000 records/s | median 13 ms, 99th percentile 18 ms | median 14 ms, 99th percentile 19 ms |
| Memory at 100,000 records/s | 15 MiB peak | 17 MiB peak |
| CPU at 100,000 records/s | 0.18 of one core | 0.24 of one core |
| Highest rate one pipeline sustains | 673,000 records/s, 45 MiB, 0.76 cores | 541,000 records/s, 47 MiB, 0.81 cores |
| Working off a backlog, windows of 1,000 | 688,000 records/s, 41 MiB | 545,000 records/s, 46 MiB |
| Working off a backlog, windows of 100,000 | 1,104,000 records/s, 39 MiB | 873,000 records/s, 41 MiB |
| Extraction and checks alone | 331 ns per record, one thread | 632 ns per record, one thread |
| 8 pipelines of 12 partitions, 20 fields | not run | 783,000 records/s, bounded by the broker, 439 MiB |

The **reference load** is 1 pipeline, 3 partitions, 5 fields, 1 KiB records and a window of 1,000
records. Unless a section says otherwise, this is what was run, with a `null_ratio` check on each
field.

**Latency** is the time from the newest record of a window being due until its result is read back
from Kafka [K, definition 3]. A record is *due* at the time the schedule gives it, whether or not
the generator or the engine is on time, so waiting is counted.

## Test setup

| | |
|---|---|
| Machine | Apple M2 Pro, 12 cores, 32 GB, macOS 26.7.3 |
| Containers | Docker 29.10.2 with 12 CPUs; the benchmark containers see 15 GiB of memory; Linux on arm64 |
| Broker | Kafka 3.9.0, one broker, plaintext, on the same machine |
| Engine | `dqstream` release build, one process, unchanged and measured from outside |
| Driver | [`tools/bench`](https://github.com/cetingokhan/dqstream/tree/main/tools/bench): generator, result checker and process watch |
| When | 22:24 UTC on 2026-12-18 to 02:25 UTC on 2026-12-19 |

Apart from the operating system's own background services (security software), nothing else of
ours ran on the machine. The system load average was usually 3 to 6 and rose above 12 at times.

A figure with a range is the median of five runs, with the lowest and highest run. The others are
single runs. A run lasts 160 s, the first 25% is warm-up and is left out; `smoke` lasts 1 min and
`soak` 10 min. A run in which the generator fell more than 1 s behind its schedule measured the
driver, not `dqstream`, and was repeated. The raw reports of both sets are in
[results-2026-12-19.json](benchmarks/results-2026-12-19.json).

## Steady load

Set 1, `null_ratio` on each field.

| Run | Rate | p50 | p99 | Largest | Peak memory | Cores |
|---|---|---|---|---|---|---|
| `smoke`, 1 min | 10,000/s | 13 ms | 20 ms | 22 ms | 12 MiB | 0.10 |
| `reference`, 5 runs | 100,000/s | 13 ms (13–14) | 18 ms (18–19) | 34 ms (29–154) | 15 MiB (14–17) | 0.18 |
| `soak`, 10 min | 100,000/s | 13 ms | 18 ms | 103 ms | 19 MiB | 0.18 |

At the reference load `dqstream` used 1.76 CPU seconds per million records.

## Sustainable throughput

Set 1, `null_ratio` on each field.

A rate is sustained when latency does not keep growing [K, definition 5]. We require, after the
warm-up, growth below 10 ms per second, at most 2 seconds of records waiting at the end, and a
generator no more than 1 s behind its schedule; the thresholds are ours. The search bisects in
steps of 60 s until the bounds are 5% apart. The upper bound is the lower of two figures: what
generator and broker carry alone, 1,018,000 records per second, and what the engine works through
on a backlog, 696,000. Every step was sustained, the last at **673,000 records per second**, which
is 97% of the backlog figure and 66% of what generator and broker carry, so the broker does not
bound it.

The rate found was then run five times, and so was 90% of it [K, experiment 1]:

| Load | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 100%: 673,000/s | 16 ms (16–17) | 117 ms (51–512) | 262 ms (134–1,398) | 45 MiB (42–49) | 0.76 | 1.13 |
| 90%: 606,000/s | 16 ms (16–16) | 283 ms (185–437) | 510 ms (471–608) | 41 MiB (37–46) | 0.69 | 1.13 |

The median latency stays near 16 ms at both loads. The 99th percentile varies between runs, from
51 ms to 512 ms at 100% and from 185 ms to 437 ms at 90%. To plan a deployment, keep the load
below the rate found, as the 90% runs do.

## Window size

Set 1. At 100,000 records per second, one run each [K, experiment 3]:

| Window | p50 | Largest | Results timed | Peak memory |
|---|---|---|---|---|
| 1,000 records | 14 ms | 58 ms | 12,000 | 16 MiB |
| 100,000 records | 14 ms | 18 ms | 120 | 15 MiB |
| 1,000,000 records | 14 ms | 25 ms | 12 | 16 MiB |
| 8 s | 14 ms | 21 ms | 42 | 14 MiB |
| 60 s | 16 ms | 20 ms | 6 | 14 MiB |

Memory does not grow with the window: records are counted and dropped, not kept.

A window over a duration closes when the next record of its partition arrives. Here records arrive
constantly; on a quiet partition the result waits for that record, or for `idle_timeout`.

## Changing load

Set 1. One run each.

**Skew** [K, experiment 4]: 100,000 records per second over 12 partitions.

| Records go to | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|
| all 12 partitions evenly | 14 ms | 17 ms | 16 MiB | 0.27 |
| one partition only | 11 ms | 18 ms | 14 MiB | 0.17 |

**Fluctuating load** [K, experiments 5, 7 and 8]: 471,000, then 155,000, then 471,000 records per
second (70%, 23%, 70% of the sustained rate, 40 s each).

| Phase | Mean latency | Worst second |
|---|---|---|
| high | 19 ms | 115 ms |
| low | 12 ms | 12 ms |
| high again | 15 ms | 20 ms |

**Overload**: 1,010,000 records per second (150% of the sustained rate) for 20 s, then 336,000
(50%). Latency grew to 13 s, and 24 s after the load dropped the backlog was gone. Every window
arrived and was right, and memory peaked at 44 MiB. The first phase is within 1% of what generator
and broker carry alone (1,018,000), and the generator fell up to 961 ms behind its schedule.

## Backlog and single thread

Set 1. How fast `dqstream` works through 1.5 million records that are already waiting, five runs
each:

| Window | Records per second | Peak memory |
|---|---|---|
| 1,000 | 688,000 (681,000–693,000) | 41 MiB |
| 100,000 | 1,104,000 (1,037,000–1,128,000) | 39 MiB |

Extracting five fields from a 1 KiB record and feeding their `null_ratio` checks takes 331 ns
(327–342) on one thread, without Kafka: about 3 million records per second. Each run is 3 million
records; the figure is the median of five. At the reference load that is about a fifth of the CPU
time (0.33 of 1.76 CPU seconds per million records); the rest goes into Kafka and the engine
around the checks.

## More checks

The second set puts four checks on every field: `null_ratio` and `duplicate_ratio` on all of
them, `text_pattern` on the two fields that hold text and `numeric_statistics` on the three that
hold numbers. The settings let the generated records pass, so the figures are the cost of checking, not of
reporting errors.
Only `null_ratio` is compared with what the generator sent. The set is chosen with
`--checks all`.

### Time per record of each check

One thread, without Kafka, 5 fields of a 1 KiB record, windows of 1,000 records; the median of
five runs of 3 million records, with the lowest and highest run.

| Checks on each field | Time per record | Records per second | More than `null_ratio` alone |
|---|---|---|---|
| `null_ratio` | 331 ns (327–342) | 3,021,000 | |
| `null_ratio` + `numeric_statistics` | 384 ns (376–393) | 2,602,000 | +53 ns |
| `null_ratio` + `text_pattern` | 403 ns (399–407) | 2,484,000 | +72 ns |
| `null_ratio` + `duplicate_ratio` | 507 ns (503–514) | 1,971,000 | +176 ns |
| all four | 632 ns (625–642) | 1,583,000 | +301 ns |

Of the checks added, `duplicate_ratio` costs the most per record. With all four the path takes
about a quarter of the CPU time of the reference load (0.63 of 2.38 CPU seconds per million
records).

### The same scenarios with both sets

Rates are in records per second. `sustainable` was searched again with each set, so its rates
differ; `fluctuating` and `overload` are relative to the rate each set sustained. Five-run figures
have the lowest and highest run in parentheses.

| Scenario | Checks | Rate | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|---|
| `smoke`, 1 min | `null_ratio` | 10,000/s | 13 ms | 20 ms | 12 MiB | 0.10 | 9.60 |
| `smoke`, 1 min | four checks | 10,000/s | 14 ms | 20 ms | 13 MiB | 0.12 | 12.44 |
| `reference`, 5 runs | `null_ratio` | 100,000/s | 13 ms (13–14) | 18 ms (18–19) | 15 MiB (14–17) | 0.18 | 1.76 |
| `reference`, 5 runs | four checks | 100,000/s | 14 ms (14–14) | 19 ms (19–19) | 17 MiB (16–25) | 0.24 | 2.38 |
| `soak`, 10 min | `null_ratio` | 100,000/s | 13 ms | 18 ms | 19 MiB | 0.18 | 1.85 |
| `soak`, 10 min | four checks | 100,000/s | 14 ms | 19 ms | 19 MiB | 0.24 | 2.37 |
| `sustainable`, 100%, 5 runs | `null_ratio` | 673,000/s | 16 ms (16–17) | 117 ms (51–512) | 45 MiB (42–49) | 0.76 | 1.13 |
| `sustainable`, 100%, 5 runs | four checks | 541,000/s | 19 ms (18–19) | 450 ms (173–579) | 47 MiB (46–53) | 0.81 | 1.50 |
| `sustainable`, 90%, 5 runs | `null_ratio` | 606,000/s | 16 ms (16–16) | 283 ms (185–437) | 41 MiB (37–46) | 0.69 | 1.13 |
| `sustainable`, 90%, 5 runs | four checks | 487,000/s | 17 ms (17–17) | 169 ms (56–260) | 47 MiB (44–50) | 0.72 | 1.48 |

With four checks, the search found 541,000 records per second sustained (every step was sustained;
the engine on a backlog reached 560,000 and generator and broker carried 1,019,000), 20% below the
673,000 of `null_ratio`. The median latency at 100,000 records per second is 1 ms higher; memory is
2 to 3 MiB higher at the reference load.

Working off a backlog of 1.5 million records, five runs each:

| Window | Checks | Records per second | Peak memory |
|---|---|---|---|
| 1,000 | `null_ratio` | 688,000 (681,000–693,000) | 41 MiB |
| 1,000 | four checks | 545,000 (539,000–551,000) | 46 MiB |
| 100,000 | `null_ratio` | 1,104,000 (1,037,000–1,128,000) | 39 MiB |
| 100,000 | four checks | 873,000 (869,000–888,000) | 41 MiB |

Window size, at 100,000 records per second, one run each:

| Window | Checks | p50 | Largest | Peak memory |
|---|---|---|---|---|
| 1,000 records | `null_ratio` | 14 ms | 58 ms | 16 MiB |
| 1,000 records | four checks | 13 ms | 36 ms | 15 MiB |
| 100,000 records | `null_ratio` | 14 ms | 18 ms | 15 MiB |
| 100,000 records | four checks | 15 ms | 19 ms | 15 MiB |
| 1,000,000 records | `null_ratio` | 14 ms | 25 ms | 16 MiB |
| 1,000,000 records | four checks | 15 ms | 25 ms | 15 MiB |
| 8 s | `null_ratio` | 14 ms | 21 ms | 14 MiB |
| 8 s | four checks | 15 ms | 22 ms | 15 MiB |
| 60 s | `null_ratio` | 16 ms | 20 ms | 14 MiB |
| 60 s | four checks | 16 ms | 22 ms | 15 MiB |

Skew, 100,000 records per second over 12 partitions, one run each:

| Records go to | Checks | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|---|
| all 12 partitions evenly | `null_ratio` | 14 ms | 17 ms | 16 MiB | 0.27 |
| all 12 partitions evenly | four checks | 14 ms | 19 ms | 23 MiB | 0.28 |
| one partition only | `null_ratio` | 11 ms | 18 ms | 14 MiB | 0.17 |
| one partition only | four checks | 11 ms | 17 ms | 17 MiB | 0.20 |

Fluctuating load (70%, 23%, 70% of the sustained rate) and overload (150%, then 50%), one run
each:

| Checks | Rates | High, mean | Low, mean | High again, mean | Worst second |
|---|---|---|---|---|---|
| `null_ratio` | 471,000, 155,000, 471,000 | 19 ms | 12 ms | 15 ms | 115 ms |
| four checks | 379,000, 124,000, 379,000 | 17 ms | 12 ms | 15 ms | 47 ms |

| Checks | Rates | Worst second | Backlog gone after | Peak memory |
|---|---|---|---|---|
| `null_ratio` | 1,010,000, then 336,000 | 13 s | 24 s | 44 MiB |
| four checks | 812,000, then 270,000 | 11 s | 20 s | 49 MiB |

### Many pipelines and fields

Four checks on each field. 8 pipelines of 12 partitions each, with 20 fields, searched for the
sustainable rate. Every step was sustained, up to **783,000 records per second**. Generator and
broker alone carried 809,000, so 97% of what they carry was reached and the limit is the broker's,
not the engine's. On a backlog the engine reached 1,335,000 records per second.

| Rate | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 783,000/s | 34 ms | 339 ms | 584 ms | 439 MiB | 4.0 | 5.15 |

One run. The memory is above the 100 MB of the plan, which is a target for the reference load
only. There is no run of this scenario with `null_ratio` alone.

## Committing to a far away broker

The engine commits the positions of a round of closed windows after the results are published.
It used to send one request per partition and wait for each; now it sends one for all of them.
This measures what the difference is when the broker is far away: 100 partitions, one commit per
partition against one commit of all 100, on a mock broker of `librdkafka` whose round trip time is
set (`commit_round_trips` in `providers/kafka/src/kafka.rs`, run with `./dqdev test --
--ignored commit_round_trips --nocapture`). **Measured on 2026-12-18**, not at the commit named
at the top of the page: one run each on the machine above, with other containers running; read
the figures as an order of magnitude.

| Round trip | One request per partition | One request for all 100 |
|---|---|---|
| none | 30 ms | 0.5 ms |
| 10 ms | 1,220 ms | 14 ms |
| 50 ms | 5,311 ms | 56 ms |

With the first, a round of closed windows over 100 partitions at 10 ms took more than a second,
during which nothing was read. This is the commit alone, on a mock broker: the end to end effect
on a remote cluster has not been measured.

## What is not measured

- One machine and one broker, with no network between hosts.
- No TLS or SASL.
- Kafka sits between generator and engine, where [K] uses a queue in memory.
- Scaling over cores [S, section 5.1] needs the driver and the broker on separate machines.
- Processing-time latency [K, experiment 6], and joins and sliding windows [K, experiments 1 and
  2], are not part of this measurement.
- Clusters, finite-stream replay and injected errors [S] are
  [planned](design/benchmarking.md#scenarios).
- Checks other than `null_ratio`, `duplicate_ratio`, `text_pattern` and `numeric_statistics`.

## Run them

With Docker only:

```bash
./dqdev bench
```

That measures `core`, `reference` and `catch-up`. Others are chosen by name, and `all` runs every
scenario; it takes hours.

```bash
./dqdev bench -- scenario sustainable windows --runs 5 --report target/results.json
```

The checks on each field are `null_ratio` unless `--checks` says otherwise. `core` measures
`null_ratio` alone, then with each other check added, then with all of them, on the reference
record. It then repeats `null_ratio` alone and all checks on records that are slower to read:
about 100 small numeric fields, unread nested objects, escaped strings, non-ASCII text, unique
values and large whole numbers, with the lane changing every 500 records instead of every record. The end to end
scenarios take `--checks all` (or one check) to put the others on every field they read:

```bash
./dqdev bench -- core
./dqdev bench -- scenario reference --checks all --runs 5 --report target/checks-all.json
```

Memory is the peak resident set of the `dqstream` process (`VmHWM`). `--max-rss-mib <n>` makes a run
fail when that peak is above n MiB; CI uses it with `smoke`, see
[the smoke benchmark in CI](development.md#the-smoke-benchmark-in-ci). The scenarios are listed in
the [design](design/benchmarking.md#scenarios).
