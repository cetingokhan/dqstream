# Benchmarks

How much load `dqstream` sustains, how late its results are, what it costs, and whether the
results stay right under load. **Measured on 2026-12-17, at commit
[`571d118`](https://github.com/cetingokhan/dqstream/commit/571d118), on one machine.** Every
window of every run below was checked against what the generator sent; a run with a wrong or
missing result is not reported. [One run failed that check](#many-pipelines-and-fields).

## The papers behind the method

- **[K]** J. Karimov, T. Rabl, A. Katsifodimos, R. Samarev, H. Heiskanen and V. Markl,
  [*Benchmarking Distributed Stream Data Processing Systems*](https://arxiv.org/abs/1802.08496),
  ICDE 2018. From it: a driver kept apart from the system under test; event-time latency of a
  windowed result (definition 3); sustainable throughput (definition 5); leaving out the first 25%
  of a run; and the ideas of experiments 1, 3, 4, 5, 7 and 8.
- **[S]** V. Papastergios and A. Gounaris,
  [*Stream DaQ: Stream-First Data Quality Monitoring*](https://arxiv.org/abs/2506.06147), 2025.
  From it: the data quality side, the catalogue of checks DQStream is compared with, and the
  scaling experiment (section 5.1), which gave [no result here](#what-is-not-measured).

The method is theirs; the workload is ours. **No figure here is comparable with a figure in either
paper:** the systems, the queries and the hardware differ. How we follow the papers and where we
differ is in the [benchmarking design](design/benchmarking.md).

## At a glance

| Question | Result |
|---|---|
| Latency at 100,000 records/s | median 13 ms, 99th percentile 19 ms |
| Memory at 100,000 records/s | 16 MiB peak |
| CPU at 100,000 records/s | 0.20 of one core |
| Highest rate one pipeline sustains | 646,000 records/s, 42 MiB, 0.76 cores |
| Working off a backlog, windows of 1,000 | 676,000 records/s, 40 MiB |
| Working off a backlog, windows of 100,000 | 1,046,000 records/s, 39 MiB |
| Extraction and checks alone | 336 ns per record, one thread |

The **reference load** is 1 pipeline, 3 partitions, 5 fields, 1 KiB records and a window of 1,000
records, with a `null_ratio` check on each field. Unless a section says otherwise, this is what
was run.

**Latency** is the time from the newest record of a window being due until its result is read back
from Kafka [K, definition 3]. A record is *due* at the time the schedule gives it, whether or not
the generator or the engine is on time, so waiting is counted.

## Test setup

| | |
|---|---|
| Machine | Apple M2 Pro, 12 cores, 32 GB, macOS 26.7.3 |
| Containers | Docker 29.10.2 with 12 CPUs and 16 GB; Linux on arm64 |
| Broker | Kafka 3.9.0, one broker, plaintext, on the same machine |
| Engine | `dqstream` release build, one process, unchanged and measured from outside |
| Driver | [`tools/bench`](https://github.com/cetingokhan/dqstream/tree/main/tools/bench): generator, result checker and process watch |

A figure with a range is the median of five runs, with the lowest and highest run. The others are
single runs. Latency runs last 160 s. The raw report is
[results-2026-12-17.json](benchmarks/results-2026-12-17.json).

## Steady load

| Run | Rate | p50 | p99 | Largest | Peak memory | Cores |
|---|---|---|---|---|---|---|
| `smoke`, 1 min | 10,000/s | 13 ms | 19 ms | 23 ms | 11 MiB | 0.10 |
| `reference`, 5 runs | 100,000/s | 13 ms (13–14) | 19 ms (18–20) | 70 ms (38–74) | 16 MiB (13–18) | 0.20 |
| `soak`, 10 min | 100,000/s | 13 ms | 18 ms | 42 ms | 15 MiB | 0.20 |

## Sustainable throughput

A rate is sustained when latency does not keep growing [K, definition 5]. We require, after the
warm-up, growth below 10 ms per second and at most 2 seconds of records waiting at the end; the
three thresholds are ours. The search bisects in steps of 60 s until the bounds are 5% apart and
found **646,000 records per second**: 668,000 was not sustained. Generator and broker alone
carried 970,000 records per second in that search, so the limit is the engine's.

The rate found was then run five times, and so was 90% of it [K, experiment 1]:

| Load | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 100%: 646,000/s | 18 ms (17–18) | 844 ms (148–1,788) | 1.2 s (0.2–1.9) | 42 MiB (40–43) | 0.76 | 1.18 |
| 90%: 581,000/s | 16 ms (16–17) | 135 ms (89–353) | 320 ms (261–581) | 41 MiB (38–45) | 0.68 | 1.16 |

At the limit the median stays low but the tail does not: take 646,000 as the edge, not as a rate
to plan for. The limit also moves with the machine. In an earlier search on the same day, when
generator and broker carried only 588,000 records per second, the rate found was 569,000.

## Window size

At 100,000 records per second, one run each [K, experiment 3]:

| Window | p50 | Largest | Results timed | Peak memory |
|---|---|---|---|---|
| 1,000 records | 13 ms | 55 ms | 12,000 | 17 MiB |
| 100,000 records | 13 ms | 20 ms | 120 | 13 MiB |
| 1,000,000 records | 14 ms | 25 ms | 12 | 12 MiB |
| 8 s | 15 ms | 19 ms | 42 | 13 MiB |
| 60 s | 17 ms | 21 ms | 6 | 13 MiB |

Memory does not grow with the window: records are counted and dropped, not kept.

A window over a duration closes when the next record of its partition arrives. Here records arrive
constantly; on a quiet partition the result waits for that record, or for `idle_timeout`.

## Changing load

One run each.

**Skew** [K, experiment 4]: 100,000 records per second over 12 partitions.

| Records go to | p50 | p99 | Peak memory | Cores |
|---|---|---|---|---|
| all 12 partitions evenly | 14 ms | 20 ms | 44 MiB | 0.25 |
| one partition only | 11 ms | 16 ms | 14 MiB | 0.16 |

**Fluctuating load** [K, experiments 5, 7 and 8]: 452,000, then 149,000, then 452,000 records per
second (70%, 23%, 70% of the sustained rate).

| Phase | Mean latency | Worst second |
|---|---|---|
| high | 17 ms | 32 ms |
| low | 12 ms | 13 ms |
| high again | 16 ms | 29 ms |

**Overload**: 969,000 records per second (150%), then 323,000 (50%). Latency grew to 11 s; 20 s
after the load dropped the backlog was gone. Every window arrived and was right, and memory peaked
at 47 MiB. The 150% phase is at the limit of generator and broker too, and the generator fell up to
2.9 s behind, so read this as *it recovers*, not as a measure of how fast.

## Many pipelines and fields

8 pipelines of 12 partitions each, with 20 fields. Every step of the search was sustained, up to
**808,000 records per second**. That is 97% of what generator and broker carried alone (836,000),
so this limit is the broker's, not the engine's; on a backlog the engine reached 1.6 million.

| Rate | p50 | p99 | Largest | Peak memory | Cores | CPU s per million records |
|---|---|---|---|---|---|---|
| 808,000/s | 19 ms | 296 ms | 591 ms | 183 MiB | 2.3 | 2.84 |

One run. Memory is above the 100 MB of the plan, which is a target for the reference load only.

Near this rate the generator fell more than 10 s behind three times, and those runs were thrown
away and repeated. An earlier attempt at this scenario, the same day, ended with 697,000 of 44.5
million records still without a result ten minutes after the last one was sent. The second attempt
did not repeat it, and **the cause is not known**. Pausing the broker for 45 s in the middle of a
reference run did not reproduce it: every window arrived and was right.

## Backlog and single thread

How fast `dqstream` works through 1.5 million records that are already waiting, five runs each:

| Window | Records per second | Peak memory |
|---|---|---|
| 1,000 | 676,000 (674,000–700,000) | 40 MiB |
| 100,000 | 1,046,000 (977,000–1,143,000) | 39 MiB |

Extracting five fields from a 1 KiB record and feeding their checks takes 336 ns (333–339) on one
thread, without Kafka: about 3 million records per second. At the reference load that is about a
fifth of the CPU time; the rest goes into Kafka and the engine around the checks.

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

- **Scaling over cores** [S, section 5.1]: no result. On 2 cores the engine sustained steps of up
  to 765,000 records per second, which was 97% of what generator and broker carried then, so more
  cores could not be told apart on this machine. It needs the driver and broker on their own
  machines.
- One machine and one broker: no network between hosts, no TLS or SASL.
- Only `null_ratio`. Checks that keep more state will use more memory and time.
- Kafka sits between generator and engine, where [K] uses a queue in memory.
- Processing-time latency [K, experiment 6], joins and sliding windows [K, experiments 1 and 2],
  clusters, finite-stream replay and injected errors [S] are
  [planned](design/benchmarking.md#scenarios), not run.
- Nothing runs these in CI yet, so a regression is only noticed when someone runs them.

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
`null_ratio` alone, then with each other check added, then with all of them; the end to end
scenarios take `--checks all` (or one check) to put the others on every field they read:

```bash
./dqdev bench -- core
./dqdev bench -- scenario reference --checks all --runs 5 --report target/checks-all.json
```

Memory is the peak resident set of the `dqstream` process (`VmHWM`). The scenarios are listed in
the [design](design/benchmarking.md#scenarios).

## What measuring changed

An earlier, simpler measurement showed 112 MiB under the steady load and 101 MiB while catching up
on macOS. Two changes followed:

- `librdkafka` read ahead up to 64 MiB whenever the engine was behind. The Kafka source now limits
  this to 16 MiB, and lets it read again after 10 ms instead of a second; the small limit with the
  default wait brought the catch-up rate down to 30,000 per second.
- With small windows, the time went into waiting for each publish and commit. The engine now takes
  up to 10,000 records before publishing, so several windows share one round trip.
