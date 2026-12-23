# Benchmarks

How much load `dqstream` sustains, how late its results are, what it costs, and whether the
results stay right under load. **Measured on 2026-12-23, at commit
[`a306474`](https://github.com/cetingokhan/dqstream/commit/a306474), on one server.** Every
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
| Latency at 100,000 records/s | median 4 ms, 99th percentile 7 ms | median 4 ms, 99th percentile 8 ms |
| Memory at 100,000 records/s | 15 MiB peak | 17 MiB peak |
| CPU at 100,000 records/s | 0.26 of one core | 0.33 of one core |
| Highest rate one pipeline sustains | 543,000 records/s, 46 MiB, 1.38 cores | 462,000 records/s, 56 MiB, 1.39 cores |
| Working off a backlog, windows of 1,000 | 561,000 records/s, 45 MiB | 455,000 records/s, 46 MiB |
| Working off a backlog, windows of 100,000 | 587,000 records/s, 44 MiB | 503,000 records/s, 45 MiB |
| Extraction and checks alone | 572 ns per record, one thread | 1,031 ns per record, one thread |
| 8 pipelines of 12 partitions, 20 fields | not run | 427,000 records/s, 93 MiB, 4.2 cores; bounded by the test setup |

The **reference load** is 1 pipeline, 3 partitions, 5 fields, 1 KiB records and a window of 1,000
records. Unless a section says otherwise, this is what was run, with a `null_ratio` check on each
field.

**Latency** is the time from the newest record of a window being due until its result is read back
from Kafka [K, definition 3]. A record is *due* at the time the schedule gives it, whether or not
the generator or the engine is on time, so waiting is counted.

## Test setup

| | |
|---|---|
| Machine | A virtual machine (VMware) with 16 virtual CPUs of an Intel Xeon Platinum 8452Y and 31 GiB of memory; Ubuntu 24.04, x86-64 |
| Containers | Two pods on a Kubernetes 1.34 node: the broker with 6 CPUs and 12 GiB, the driver and the engine together with 6 CPUs and 4 GiB |
| Broker | Kafka 3.9.0, one broker, plaintext, on the same machine, **its data in memory** (a `tmpfs`) |
| Engine | `dqstream` release build, one process, unchanged and measured from outside |
| Driver | [`tools/bench`](https://github.com/cetingokhan/dqstream/tree/main/tools/bench): generator, result checker and process watch |
| When | 16:11 to 19:10 UTC on 2026-12-23 |

The disk of this machine is too slow for the higher rates: it would have been the disk that is
measured. So the broker kept its data in memory, and about 6 GiB of the input at a time
(`--keep-gib 6`; 4 for the run with many pipelines). Latency and throughput on a broker that
writes to a disk depend on that disk.

The machine was not ours alone. Its other services kept running, but were nearly idle: the system
load average was below 1.6 half of the time, with our own runs counted.

A figure with a range is the median of five runs, with the lowest and highest run. The others are
single runs. A run lasts 160 s, the first 25% is warm-up and is left out; `smoke` lasts 1 min and
`soak` 10 min. A run in which the generator fell more than 1 s behind its schedule measures the
driver, not `dqstream`, and is repeated; this did not happen. The raw reports of both sets are in
[results-2026-12-23.json](benchmarks/results-2026-12-23.json).

**Do not compare these figures with the earlier ones** of 2026-12-19
([results-2026-12-19.json](benchmarks/results-2026-12-19.json)), which come from a laptop with an
Apple M2 Pro. One core of that laptop is faster: extracting and checking a record with the commit
measured here takes 348 ns there and 572 ns on this server.

## Steady load

Set 1, `null_ratio` on each field.

| Run | Rate | p50 | p99 | Largest | Peak memory | Cores |
|---|---|---|---|---|---|---|
| `smoke`, 1 min | 10,000/s | 3 ms | 6 ms | 6 ms | 13 MiB | 0.08 |
| `reference`, 5 runs | 100,000/s | 4 ms (4–4) | 7 ms (7–7) | 13 ms (12–21) | 15 MiB (15–15) | 0.26 |
| `soak`, 10 min | 100,000/s | 4 ms | 7 ms | 13 ms | 15 MiB | 0.26 |

At the reference load `dqstream` used 2.57 CPU seconds per million records.

## Sustainable throughput

Set 1, `null_ratio` on each field.

A rate is sustained when latency does not keep growing [K, definition 5]. We require, after the
warm-up, growth below 10 ms per second, at most 2 seconds of records waiting at the end, and a
generator no more than 1 s behind its schedule; the thresholds are ours. The search bisects in
steps of 60 s until the bounds are 5% apart. The upper bound is the lower of two figures: what
generator and broker carry alone, 751,000 records per second, and what the engine works through
on a backlog, 562,000. Every step was sustained, the last at **543,000 records per second**, which
is 97% of the backlog figure and 72% of what generator and broker carry, so the broker does not
bound it.

The rate found was then run five times, and so was 90% of it [K, experiment 1]:

| Load | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 100%: 543,000/s | 9 ms (9–10) | 31 ms (30–34) | 50 ms (45–58) | 46 MiB (43–49) | 1.38 | 2.54 |
| 90%: 489,000/s | 8 ms (8–8) | 24 ms (23–26) | 41 ms (36–54) | 26 MiB (25–38) | 1.18 | 2.41 |

To plan a deployment, keep the load below the rate found: at 90% of it, latency and memory are
lower.

## Window size

Set 1. At 100,000 records per second, one run each [K, experiment 3]:

| Window | p50 | Largest | Results timed | Peak memory |
|---|---|---|---|---|
| 1,000 records | 4 ms | 18 ms | 12,000 | 15 MiB |
| 100,000 records | 5 ms | 11 ms | 120 | 15 MiB |
| 1,000,000 records | 3 ms | 7 ms | 12 | 15 MiB |
| 8 s | 4 ms | 8 ms | 42 | 15 MiB |
| 60 s | 4 ms | 6 ms | 6 | 15 MiB |

Memory does not grow with the window: records are counted and dropped, not kept.

A window over a duration closes when the next record of its partition arrives. Here records arrive
constantly; on a quiet partition the result waits for that record, or for `idle_timeout`.

## Changing load

Set 1. One run each.

**Skew** [K, experiment 4]: 100,000 records per second over 12 partitions.

| Records go to | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|
| all 12 partitions evenly | 4 ms | 7 ms | 16 MiB | 0.40 |
| one partition only | 5 ms | 9 ms | 16 MiB | 0.23 |

**Fluctuating load** [K, experiments 5, 7 and 8]: 380,000, then 125,000, then 380,000 records per
second (70%, 23%, 70% of the sustained rate, 40 s each).

| Phase | Mean latency | Worst second |
|---|---|---|
| high | 6 ms | 7 ms |
| low | 4 ms | 4 ms |
| high again | 6 ms | 7 ms |

**Overload**: 815,000 records per second (150% of the sustained rate) for 20 s, then 272,000
(50%). Latency grew to 7.3 s, and 12 s after the load dropped the backlog was gone. Every window
arrived and was right, and memory peaked at 49 MiB. The generator kept its schedule, although the
first phase is above the 751,000 that generator and broker carried in the test before the search.

## Backlog and single thread

Set 1. How fast `dqstream` works through 1.5 million records that are already waiting, five runs
each:

| Window | Records per second | Peak memory |
|---|---|---|
| 1,000 | 561,000 (556,000–569,000) | 45 MiB |
| 100,000 | 587,000 (576,000–592,000) | 44 MiB |

Extracting five fields from a 1 KiB record and feeding their `null_ratio` checks takes 572 ns
(559–593) on one thread, without Kafka: about 1.7 million records per second. Each run is 3 million
records; the figure is the median of five. At the reference load that is about a fifth of the CPU
time (0.57 of 2.57 CPU seconds per million records); the rest goes into Kafka and the engine
around the checks.

Records that are slower to read, measured the same way:

| Records | `null_ratio` | Four checks |
|---|---|---|
| the reference record | 572 ns (559–593) | 1,031 ns (1,010–1,059) |
| large whole numbers | 571 ns (566–589) | 928 ns (920–946) |
| non-ASCII text | 575 ns (556–578) | 998 ns (986–1,002) |
| unique values | 588 ns (571–615) | 1,124 ns (1,110–1,145) |
| escaped strings | 2,446 ns (2,435–2,457) | 2,880 ns (2,865–2,916) |
| unread nested objects | 2,464 ns (2,443–2,486) | 3,001 ns (2,892–3,032) |
| about 100 small numeric fields | 3,104 ns (3,087–3,133) | 3,551 ns (3,519–3,594) |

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

| Checks | Time per record | Records per second | More than `null_ratio` alone |
|---|---|---|---|
| `null_ratio` | 572 ns (559–593) | 1,747,000 | |
| `null_ratio` + `numeric_statistics` | 643 ns (640–655) | 1,555,000 | +71 ns |
| `null_ratio` + `text_pattern` | 653 ns (644–654) | 1,532,000 | +80 ns |
| `null_ratio` + `psi_drift` | 677 ns (666–687) | 1,478,000 | +104 ns |
| `null_ratio` + a rule over three fields | 679 ns (666–696) | 1,472,000 | +107 ns |
| `null_ratio` + `duplicate_ratio` | 822 ns (819–824) | 1,216,000 | +250 ns |
| the four checks | 1,031 ns (1,010–1,059) | 970,000 | +459 ns |

The four checks are those of the second set, so without `psi_drift` and the rule. A check is on
each field it reads. The rule is one for the record:
`amount >= 0 && limit <= 1000 && currency != "none"`. Of the checks added, `duplicate_ratio` costs
the most per record. With the four checks the path takes about a third of the CPU time of the
reference load (1.03 of 3.34 CPU seconds per million records).

### The same scenarios with both sets

Rates are in records per second. `sustainable` was searched again with each set, so its rates
differ; `fluctuating` and `overload` are relative to the rate each set sustained. Five-run figures
have the lowest and highest run in parentheses.

| Scenario | Checks | Rate | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|---|
| `smoke`, 1 min | `null_ratio` | 10,000/s | 3 ms | 6 ms | 13 MiB | 0.08 | 8.18 |
| `smoke`, 1 min | four checks | 10,000/s | 3 ms | 6 ms | 15 MiB | 0.09 | 8.91 |
| `reference`, 5 runs | `null_ratio` | 100,000/s | 4 ms (4–4) | 7 ms (7–7) | 15 MiB (15–15) | 0.26 | 2.57 |
| `reference`, 5 runs | four checks | 100,000/s | 4 ms (4–4) | 8 ms (8–8) | 17 MiB (16–17) | 0.33 | 3.34 |
| `soak`, 10 min | `null_ratio` | 100,000/s | 4 ms | 7 ms | 15 MiB | 0.26 | 2.63 |
| `soak`, 10 min | four checks | 100,000/s | 4 ms | 8 ms | 17 MiB | 0.34 | 3.39 |
| `sustainable`, 100%, 5 runs | `null_ratio` | 543,000/s | 9 ms (9–10) | 31 ms (30–34) | 46 MiB (43–49) | 1.38 | 2.54 |
| `sustainable`, 100%, 5 runs | four checks | 462,000/s | 15 ms (13–20) | 48 ms (46–76) | 56 MiB (49–59) | 1.39 | 3.00 |
| `sustainable`, 90%, 5 runs | `null_ratio` | 489,000/s | 8 ms (8–8) | 24 ms (23–26) | 26 MiB (25–38) | 1.18 | 2.41 |
| `sustainable`, 90%, 5 runs | four checks | 416,000/s | 9 ms (9–10) | 41 ms (33–53) | 55 MiB (34–56) | 1.25 | 3.02 |

With four checks, the search found 462,000 records per second sustained (every step was sustained;
the engine on a backlog reached 477,000 and generator and broker carried 796,000), 15% below the
543,000 of `null_ratio`. At the reference load the median latency is the same and memory is 2 MiB
higher.

Working off a backlog of 1.5 million records, five runs each:

| Window | Checks | Records per second | Peak memory |
|---|---|---|---|
| 1,000 | `null_ratio` | 561,000 (556,000–569,000) | 45 MiB |
| 1,000 | four checks | 455,000 (447,000–465,000) | 46 MiB |
| 100,000 | `null_ratio` | 587,000 (576,000–592,000) | 44 MiB |
| 100,000 | four checks | 503,000 (500,000–505,000) | 45 MiB |

Window size, at 100,000 records per second, one run each:

| Window | Checks | p50 | Largest | Peak memory |
|---|---|---|---|---|
| 1,000 records | `null_ratio` | 4 ms | 18 ms | 15 MiB |
| 1,000 records | four checks | 4 ms | 14 ms | 17 MiB |
| 100,000 records | `null_ratio` | 5 ms | 11 ms | 15 MiB |
| 100,000 records | four checks | 5 ms | 11 ms | 16 MiB |
| 1,000,000 records | `null_ratio` | 3 ms | 7 ms | 15 MiB |
| 1,000,000 records | four checks | 5 ms | 8 ms | 16 MiB |
| 8 s | `null_ratio` | 4 ms | 8 ms | 15 MiB |
| 8 s | four checks | 6 ms | 9 ms | 16 MiB |
| 60 s | `null_ratio` | 4 ms | 6 ms | 15 MiB |
| 60 s | four checks | 4 ms | 6 ms | 16 MiB |

Skew, 100,000 records per second over 12 partitions, one run each:

| Records go to | Checks | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|---|
| all 12 partitions evenly | `null_ratio` | 4 ms | 7 ms | 16 MiB | 0.40 |
| all 12 partitions evenly | four checks | 4 ms | 8 ms | 18 MiB | 0.45 |
| one partition only | `null_ratio` | 5 ms | 9 ms | 16 MiB | 0.23 |
| one partition only | four checks | 6 ms | 9 ms | 16 MiB | 0.30 |

Fluctuating load (70%, 23%, 70% of the sustained rate) and overload (150%, then 50%), one run
each:

| Checks | Rates | High, mean | Low, mean | High again, mean | Worst second |
|---|---|---|---|---|---|
| `null_ratio` | 380,000, 125,000, 380,000 | 6 ms | 4 ms | 6 ms | 7 ms |
| four checks | 323,000, 106,000, 323,000 | 7 ms | 4 ms | 7 ms | 13 ms |

| Checks | Rates | Worst second | Backlog gone after | Peak memory |
|---|---|---|---|---|
| `null_ratio` | 815,000, then 272,000 | 7.3 s | 12 s | 49 MiB |
| four checks | 693,000, then 231,000 | 8.5 s | 15 s | 55 MiB |

### Many pipelines and fields

Four checks on each field. 8 pipelines of 12 partitions each, with 20 fields, searched for the
sustainable rate. Every step was sustained, up to **427,000 records per second**. Generator and
broker alone carried 441,000, so 97% of what they carry was reached, and the engine is not the
limit: on a backlog it reached 782,000 records per second. The driver and the engine share 6 CPUs,
and during this scenario they often used all of them, so the figure is that of this setup and not
the most that `dqstream` can do.

| Rate | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 427,000/s | 29 ms | 64 ms | 96 ms | 93 MiB | 4.2 | 9.78 |

One run. There is no run of this scenario with `null_ratio` alone.

## Committing to a far away broker

The engine commits the positions of a round of closed windows after the results are published.
It used to send one request per partition and wait for each; now it sends one for all of them.
This measures what the difference is when the broker is far away: 100 partitions, one commit per
partition against one commit of all 100, on a mock broker of `librdkafka` whose round trip time is
set (`commit_round_trips` in `providers/kafka/src/kafka.rs`, run with `./dqdev test --
--ignored commit_round_trips --nocapture`). **Measured on 2026-12-18**, not at the commit named
at the top of the page: one run each on a laptop with an Apple M2 Pro, with other containers
running; read the figures as an order of magnitude.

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
- A broker that writes to a disk; its data was in memory.
- No TLS or SASL.
- Kafka sits between generator and engine, where [K] uses a queue in memory.
- Scaling over cores [S, section 5.1] needs the driver and the broker on separate machines.
- Processing-time latency [K, experiment 6], and joins and sliding windows [K, experiments 1 and
  2], are not part of this measurement.
- Clusters, finite-stream replay and injected errors [S] are
  [planned](design/benchmarking.md#scenarios).
- `psi_drift` and rules over several fields end to end; only their time per record is measured.
- Other checks than those named here.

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

The broker keeps about 12 GiB of the input during a run. `--keep-gib <n>` changes that, for a broker
whose data is in memory, or a small disk. A run fails if records are dropped before they are read.

Memory is the peak resident set of the `dqstream` process (`VmHWM`). `--max-rss-mib <n>` makes a run
fail when that peak is above n MiB; CI uses it with `smoke`, see
[the smoke benchmark in CI](development.md#the-smoke-benchmark-in-ci). The scenarios are listed in
the [design](design/benchmarking.md#scenarios).
