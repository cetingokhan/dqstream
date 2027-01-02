# Benchmarks

How much load `dqstream` sustains, how late its results are, what it costs, and whether the
results stay right under load. **Measured on 2026-12-27, at commit
[`1b5cf09`](https://github.com/cetingokhan/dqstream/commit/1b5cf09), on one server.** Every
window of every run below was checked: its result had to arrive once, with the `null_ratio` that
the generator sent; a run with a wrong or missing result is not reported.

The measurement has two sets. In the first, every field has one check, `null_ratio`. In the
second, six checks look at every record: `null_ratio`, `duplicate_ratio`, `text_pattern`,
`numeric_statistics` and `value_type` on the fields they read, and `schema_drift` on the object that
holds the fields. Each table says which set it shows; the sets are compared in
[More checks](#more-checks).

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

The method comes from the papers and the workload is our own. **Do not compare a figure here with one in either
paper:** the systems, the queries and the hardware differ. How we follow the papers and where we
differ is in the [benchmarking design](design/benchmarking.md).

## At a glance

| Question | `null_ratio` on each field | Six checks |
|---|---|---|
| Latency at 100,000 records/s | median 4 ms, 99th percentile 7 ms | median 5 ms, 99th percentile 8 ms |
| Memory at 100,000 records/s | 15 MiB peak | 17 MiB peak |
| CPU at 100,000 records/s | 0.26 of one core | 0.36 of one core |
| Highest rate one pipeline sustains | 561,000 records/s, 52 MiB, 1.46 cores | 382,500 records/s, 57 MiB, 1.24 cores |
| Working off a backlog, windows of 1,000 | 557,000 records/s, 43 MiB | 419,000 records/s, 50 MiB |
| Working off a backlog, windows of 100,000 | 576,000 records/s, 44 MiB | 470,000 records/s, 47 MiB |
| Extraction and checks alone | 610 ns per record, one thread | 1,202 ns per record, one thread |
| 8 pipelines of 12 partitions, 20 fields | not run | 428,000 records/s, 106 MiB, 4.1 cores; bounded by the test setup |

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
| When | 18:24 to 22:04 UTC on 2026-12-27; the time per record on 2026-12-28 |

The disk of this machine is too slow for the higher rates: it would have been the disk that is
measured. So the broker kept its data in memory, and about 6 GiB of the input at a time
(`--keep-gib 6`; 4 for the run with many pipelines). Latency and throughput on a broker that
writes to a disk depend on that disk.

Other services on the machine kept running and were nearly idle.

A figure with a range is the median of five runs, with the lowest and highest run. The others are
single runs. A run lasts 160 s, the first 25% is warm-up and is left out; `smoke` lasts 1 min and
`soak` 10 min. A run in which the generator fell more than 1 s behind its schedule measures the
driver, not `dqstream`, and is repeated; this did not happen. The raw reports of both sets are in
[results-2026-12-27.json](benchmarks/results-2026-12-27.json).

## Steady load

Set 1, `null_ratio` on each field.

| Run | Rate | p50 | p99 | Largest | Peak memory | Cores |
|---|---|---|---|---|---|---|
| `smoke`, 1 min | 10,000/s | 3 ms | 6 ms | 6 ms | 14 MiB | 0.09 |
| `reference`, 5 runs | 100,000/s | 4 ms (4–4) | 7 ms (7–7) | 12 ms (11–13) | 15 MiB (15–16) | 0.26 |
| `soak`, 10 min | 100,000/s | 4 ms | 7 ms | 36 ms | 17 MiB | 0.27 |

At the reference load `dqstream` used 2.61 CPU seconds per million records.

## Sustainable throughput

Set 1, `null_ratio` on each field.

A rate is sustained when latency does not keep growing [K, definition 5]. We require, after the
warm-up, growth below 10 ms per second, at most 2 seconds of records waiting at the end, and a
generator no more than 1 s behind its schedule; the thresholds are ours. The search bisects in
steps of 60 s until the bounds are 5% apart. The upper bound is the lower of two figures: what
generator and broker carry alone, 743,000 records per second, and what the engine works through
on a backlog, 580,000. Every step was sustained, the last at **561,000 records per second**, which
is 97% of the backlog figure and 75% of what generator and broker carry, so the broker does not
bound it.

The rate found was then run five times, and so was 90% of it [K, experiment 1]:

| Load | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 100%: 561,000/s | 11 ms (11–11) | 51 ms (50–62) | 81 ms (75–87) | 52 MiB (48–52) | 1.46 | 2.60 |
| 90%: 504,900/s | 8 ms (8–8) | 30 ms (28–51) | 72 ms (59–131) | 46 MiB (40–50) | 1.24 | 2.45 |

To plan a deployment, keep the load below the rate found: at 90% of it, latency and memory are
lower.

## Window size

Set 1. At 100,000 records per second, one run each [K, experiment 3]:

| Window | p50 | Largest | Results timed | Peak memory |
|---|---|---|---|---|
| 1,000 records | 4 ms | 13 ms | 12,000 | 16 MiB |
| 100,000 records | 4 ms | 8 ms | 120 | 15 MiB |
| 1,000,000 records | 5 ms | 7 ms | 12 | 15 MiB |
| 8 s | 5 ms | 7 ms | 42 | 15 MiB |
| 60 s | 4 ms | 11 ms | 6 | 15 MiB |

Memory does not grow with the window: records are counted and dropped, not kept.

A window over a duration closes when the next record of its partition arrives. Here records arrive
constantly; on a quiet partition the result waits for that record, or for `idle_timeout`.

## Changing load

Set 1. One run each.

**Skew** [K, experiment 4]: 100,000 records per second over 12 partitions.

| Records go to | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|
| all 12 partitions evenly | 4 ms | 7 ms | 16 MiB | 0.40 |
| one partition only | 5 ms | 8 ms | 15 MiB | 0.23 |

**Fluctuating load** [K, experiments 5, 7 and 8]: 392,700, then 129,000, then 392,700 records per
second (70%, 23%, 70% of the sustained rate, 40 s each).

| Phase | Mean latency | Worst second |
|---|---|---|
| high | 7 ms | 9 ms |
| low | 4 ms | 4 ms |
| high again | 7 ms | 9 ms |

**Overload**: 841,500 records per second (150% of the sustained rate) for 20 s, then 280,500
(50%). Latency grew to 8.5 s, and 15 s after the load dropped the backlog was gone. Every window
arrived and was right, and memory peaked at 51 MiB. The generator kept its schedule, although the
first phase is above the 743,000 that generator and broker carried in the test before the search.

## Backlog and single thread

Set 1. How fast `dqstream` works through 1.5 million records that are already waiting, five runs
each:

| Window | Records per second | Peak memory |
|---|---|---|
| 1,000 | 557,000 (554,000–573,000) | 43 MiB |
| 100,000 | 576,000 (572,000–578,000) | 44 MiB |

Extracting five fields from a 1 KiB record and feeding their `null_ratio` checks takes 610 ns
(600–632) on one thread, without Kafka: about 1.6 million records per second. Each run is 3 million
records; the figure is the median of five. At the reference load that is about a fifth of the CPU
time (0.61 of 2.61 CPU seconds per million records); the rest goes into Kafka and the engine
around the checks.

Records that are slower to read, measured the same way:

| Records | `null_ratio` | Six checks |
|---|---|---|
| the reference record | 610 ns (600–632) | 1,202 ns (1,195–1,236) |
| large whole numbers | 606 ns (598–607) | 1,128 ns (1,107–1,153) |
| non-ASCII text | 589 ns (589–625) | 1,182 ns (1,172–1,226) |
| unique values | 619 ns (615–626) | 1,306 ns (1,270–1,322) |
| escaped strings | 2,463 ns (2,451–2,501) | 3,089 ns (3,064–3,096) |
| unread nested objects | 2,541 ns (2,518–2,553) | 3,237 ns (3,205–3,263) |
| about 100 small numeric fields | 3,296 ns (3,274–3,361) | 5,800 ns (5,772–5,976) |

In two of these shapes the records do not match the list of `schema_drift`: almost all of the about
100 numeric fields are unexpected, and the records with nested objects lack one field and have
another. Records that match cost less, see [the design](design/schema-checks.md#measurements).

Where the compiler puts the code moves these figures by some percent: another build of the same code
took 576 ns with `null_ratio` and 1,197 ns with the six checks on the reference record.

## More checks

The second set puts six checks on the record: `null_ratio`, `duplicate_ratio` and `value_type` on
all fields, `text_pattern` on the two that hold text, `numeric_statistics` on the three that hold
numbers, and `schema_drift` on the object that holds them, with the names of all its fields. The
settings let the generated records pass, so the figures leave out the cost of reporting errors.
Every observed value is compared with what the generator sent, except those of `numeric_statistics`,
which only have to pass. The set is chosen with `--checks all`.

### Time per record of each check

One thread, without Kafka, 5 fields of a 1 KiB record, windows of 1,000 records; the median of
five runs of 3 million records, with the lowest and highest run.

| Checks | Time per record | Records per second | More than `null_ratio` alone |
|---|---|---|---|
| `null_ratio` | 610 ns (600–632) | 1,641,000 | |
| `null_ratio` + `schema_drift` | 665 ns (640–680) | 1,504,000 | +56 ns |
| `null_ratio` + `numeric_statistics` | 666 ns (657–692) | 1,501,000 | +57 ns |
| `null_ratio` + `text_pattern` | 680 ns (677–683) | 1,470,000 | +71 ns |
| `null_ratio` + `psi_drift` | 684 ns (676–698) | 1,463,000 | +74 ns |
| `null_ratio` + `value_type` | 695 ns (685–699) | 1,438,000 | +86 ns |
| `null_ratio` + a rule over three fields | 721 ns (711–729) | 1,388,000 | +111 ns |
| `null_ratio` + `duplicate_ratio` | 867 ns (862–877) | 1,154,000 | +257 ns |
| the six checks | 1,202 ns (1,195–1,236) | 832,000 | +593 ns |

The six checks are those of the second set, so without `psi_drift` and the rule. A check is on
each field it reads. The rule is one for the record:
`amount >= 0 && limit <= 1000 && currency != "none"`. Of the checks added, `duplicate_ratio` costs
the most per record. With the six checks the path takes about a third of the CPU time of the
reference load (1.20 of 3.62 CPU seconds per million records).

### The same scenarios with both sets

Rates are in records per second. `sustainable` was searched again with each set, so its rates
differ; `fluctuating` and `overload` are relative to the rate each set sustained. Five-run figures
have the lowest and highest run in parentheses.

| Scenario | Checks | Rate | p50 | p99 | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|---|
| `smoke`, 1 min | `null_ratio` | 10,000/s | 3 ms | 6 ms | 14 MiB | 0.09 | 8.56 |
| `smoke`, 1 min | six checks | 10,000/s | 3 ms | 6 ms | 15 MiB | 0.10 | 10.07 |
| `reference`, 5 runs | `null_ratio` | 100,000/s | 4 ms (4–4) | 7 ms (7–7) | 15 MiB (15–16) | 0.26 | 2.61 |
| `reference`, 5 runs | six checks | 100,000/s | 5 ms (5–5) | 8 ms (8–8) | 17 MiB (17–18) | 0.36 | 3.62 |
| `soak`, 10 min | `null_ratio` | 100,000/s | 4 ms | 7 ms | 17 MiB | 0.27 | 2.67 |
| `soak`, 10 min | six checks | 100,000/s | 5 ms | 8 ms | 18 MiB | 0.37 | 3.74 |
| `sustainable`, 100%, 5 runs | `null_ratio` | 561,000/s | 11 ms (11–11) | 51 ms (50–62) | 52 MiB (48–52) | 1.46 | 2.60 |
| `sustainable`, 100%, 5 runs | six checks | 425,000/s | 19 ms (15–411) | 116 ms (56–2,292) | 58 MiB (56–60) | 1.36 | 3.20 |
| `sustainable`, 90%, 5 runs | `null_ratio` | 504,900/s | 8 ms (8–8) | 30 ms (28–51) | 46 MiB (40–50) | 1.24 | 2.45 |
| `sustainable`, 90%, 5 runs | six checks | 382,500/s | 9 ms (9–9) | 49 ms (42–55) | 57 MiB (51–60) | 1.24 | 3.24 |

With six checks, the search ended at 425,000 records per second (every step was sustained; the engine
on a backlog reached 439,000 and generator and broker carried 748,000). But one of the five runs at that
rate was not sustained: its latency grew by 23 ms per second, 1.5 s of records were waiting at the end
and the 99th percentile reached 2.3 s. At 90% of it all five runs were alike, so **382,500** is the
figure above, 32% below the 561,000 of `null_ratio`. At the reference load the median latency is 1 ms and memory 2 MiB higher.

Working off a backlog of 1.5 million records, five runs each:

| Window | Checks | Records per second | Peak memory |
|---|---|---|---|
| 1,000 | `null_ratio` | 557,000 (554,000–573,000) | 43 MiB |
| 1,000 | six checks | 419,000 (416,000–423,000) | 50 MiB |
| 100,000 | `null_ratio` | 576,000 (572,000–578,000) | 44 MiB |
| 100,000 | six checks | 470,000 (461,000–470,000) | 47 MiB |

The same without the two checks of the schema, so with `null_ratio`, `duplicate_ratio`,
`text_pattern` and `numeric_statistics`: 457,000 records per second on the backlog with windows of
1,000 and 490,000 with windows of 100,000, 451,000 sustained, and 0.34 of a core with a median of
4 ms at the reference load.

Window size, at 100,000 records per second, one run each:

| Window | Checks | p50 | Largest | Peak memory |
|---|---|---|---|---|
| 1,000 records | `null_ratio` | 4 ms | 13 ms | 16 MiB |
| 1,000 records | six checks | 5 ms | 13 ms | 18 MiB |
| 100,000 records | `null_ratio` | 4 ms | 8 ms | 15 MiB |
| 100,000 records | six checks | 5 ms | 9 ms | 17 MiB |
| 1,000,000 records | `null_ratio` | 5 ms | 7 ms | 15 MiB |
| 1,000,000 records | six checks | 5 ms | 8 ms | 17 MiB |
| 8 s | `null_ratio` | 5 ms | 7 ms | 15 MiB |
| 8 s | six checks | 5 ms | 9 ms | 17 MiB |
| 60 s | `null_ratio` | 4 ms | 11 ms | 15 MiB |
| 60 s | six checks | 5 ms | 9 ms | 16 MiB |

Skew, 100,000 records per second over 12 partitions, one run each:

| Records go to | Checks | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|---|
| all 12 partitions evenly | `null_ratio` | 4 ms | 7 ms | 16 MiB | 0.40 |
| all 12 partitions evenly | six checks | 5 ms | 9 ms | 20 MiB | 0.48 |
| one partition only | `null_ratio` | 5 ms | 8 ms | 15 MiB | 0.23 |
| one partition only | six checks | 6 ms | 9 ms | 17 MiB | 0.34 |

Fluctuating load (70%, 23%, 70% of the sustained rate) and overload (150%, then 50%), one run
each:

| Checks | Rates | High, mean | Low, mean | High again, mean | Worst second |
|---|---|---|---|---|---|
| `null_ratio` | 392,700, 129,000, 392,700 | 7 ms | 4 ms | 7 ms | 9 ms |
| six checks | 297,500, 97,750, 297,500 | 7 ms | 4 ms | 7 ms | 13 ms |

| Checks | Rates | Worst second | Backlog gone after | Peak memory |
|---|---|---|---|---|
| `null_ratio` | 841,500, then 280,500 | 8.5 s | 15 s | 51 MiB |
| six checks | 637,500, then 212,500 | 8.7 s | 16 s | 55 MiB |

### Many pipelines and fields

Six checks. 8 pipelines of 12 partitions each, with 20 fields, searched for the
sustainable rate. Every step was sustained, up to **428,000 records per second**. Generator and
broker alone carried 442,000, so 97% of what they carry was reached, and the engine is not the
limit: on a backlog it reached 770,000 records per second. The driver and the engine share 6 CPUs,
and during this scenario they often used all of them, so the figure is that of this setup and not
the most that `dqstream` can do.

| Rate | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 428,000/s | 44 ms | 94 ms | 120 ms | 106 MiB | 4.1 | 9.49 |

One run. There is no run of this scenario with `null_ratio` alone.

## Committing to a distant broker

The engine commits the positions of a round of closed windows after the results are published,
in one request for all partitions. This measures what that saves when the broker is far away: 100
partitions, one commit per partition against one commit of all 100, on a mock broker of `librdkafka` whose round trip time is
set (`commit_round_trips` in `providers/kafka/src/kafka.rs`, run with `./dqdev test --
--ignored commit_round_trips --nocapture`). **Measured on 2026-12-18**, not at the commit named
at the top of the page: one run each on an Apple M2 Pro, with other containers
running; read the figures as an order of magnitude.

| Round trip | One request per partition | One request for all 100 |
|---|---|---|
| none | 30 ms | 0.5 ms |
| 10 ms | 1,220 ms | 14 ms |
| 50 ms | 5,311 ms | 56 ms |

This is the commit alone, on a mock broker: the end to end effect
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

`--window-records <n>` makes the windows n records long instead of 1,000. `--metrics on` sets the [metrics address](running.md#metrics) of `dqstream`, and
`--metrics scraped` also reads it once a second, to measure what the metrics cost. Without the
option the address is not set, as in the published figures.

Memory is the peak resident set of the `dqstream` process (`VmHWM`). `--max-rss-mib <n>` makes a run
fail when that peak is above n MiB; CI uses it with `smoke`, see
[the smoke benchmark in CI](development.md#the-smoke-benchmark-in-ci). The scenarios are listed in
the [design](design/benchmarking.md#scenarios).
