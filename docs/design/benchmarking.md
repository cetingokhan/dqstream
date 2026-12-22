# Design: benchmarking

Status: 2026-12-20. The driver, the scenarios up to `scaling`, `core`, the `--checks` option and
the `--max-rss-mib` limit are implemented, and CI runs `smoke` with that limit. Every scenario but
`scaling` was published on 2026-12-19, with `null_ratio` alone and with four checks on each field
(`dense` with four checks only). **Not yet:** direct mode, `replay`, injected errors, adapters for
other tools and, with their features, the join, sliding window and cluster experiments. How to run
the benchmarks, and what they measured, is in [benchmarks](../benchmarks.md).

## Goal

Numbers a user can trust and repeat: how much load DQStream sustains, how late its results are,
what it costs in memory and CPU, and whether the results are correct under that load.

There is no standard benchmark for data quality on streams. This design takes its method and its
experiments from two papers:

- J. Karimov et al., [*Benchmarking Distributed Stream Data Processing
  Systems*](https://arxiv.org/abs/1802.08496), ICDE 2018, called **Karimov** below. It gives the
  method: a driver kept apart from the system under test, latency of windowed results, and
  sustainable throughput.
- V. Papastergios and A. Gounaris, [*Stream DaQ: Stream-First Data Quality
  Monitoring*](https://arxiv.org/abs/2506.06147), 2025, called **Stream DaQ** below. It gives the
  data quality side: a catalogue of checks, window settings and a baseline to compare with.

## Principles

1. **Measure from outside.** The driver generates, observes and measures; `dqstream` runs
   unchanged and reports nothing about itself.
2. **A wrong result voids the run.** The driver knows what every window must say.
3. **Time counts from when a record was due,** not from when it was sent or read, so that waiting
   is not left out (coordinated omission).
4. **One command repeats a run.** Fixed seed, scenario in code, report with hardware and versions.

## Driver and system under test

```text
 driver (one process)                                system under test
 ┌─────────────────────────┐    Kafka input topic    ┌──────────┐
 │ generator ── schedule ──┼───────────────────────▶ │          │
 │                         │                         │ dqstream │
 │ observer: checks and  ◀─┼───────────────────────  │          │
 │ times every result      │    Kafka result topic   └──────────┘
 │ process watch: RSS, CPU │
 └─────────────────────────┘
```

**Generator.** Record `n` of a lane is a pure function of the lane and `n`: its bytes, which
fields are null, and when it is due. The due time is written as the record's
timestamp, whether or not the generator is on time. If the generator falls more than a set limit
behind its schedule, the run is void: the driver was measured, not DQStream.

**Queue.** Karimov puts an in-memory queue between generator and system and warns that a message
broker becomes the bottleneck. DQStream reads from a broker, so Kafka stays and is that queue.
This is our main departure from the paper, and it has a price:

- Before a sustained rate is reported, the driver measures what generator and broker carry with a
  consumer that does nothing. A result above 80% of that ceiling is reported as *bounded by the
  broker*.
- Driver and broker belong on another machine than `dqstream`. Results measured on one machine
  say so. At 1 KiB per record a 1 Gb/s link carries about 120,000 records per second, so higher
  rates need a faster one.

**Direct mode** (not yet built). To see the engine without a broker, the benchmark builds its own binary with a
generator source and a measuring output, as any [provider](providers.md) would be added. Driver
and engine then share a process, so its numbers are diagnostics and are not published.

## Metrics

### Latency

A result covers a window. Following Karimov (definition 3), its event time is the latest event
time among the records it was made of. DQStream already reports that as `window.end_time`, so the
[result contract](../contracts.md) needs no change.

| Metric | Definition | Measured in |
|---|---|---|
| Event-time latency | Time the observer receives the result − `window.end_time` | Kafka and direct mode |
| Processing-time latency | Time the output gets the result − time the source handed over the window's latest record | Direct mode only |

Reported: average, minimum, maximum, p50, p90, p95, p99, the number of samples, and the values
over time. A percentile is left out when there are too few samples for it: p99 needs at least 100
windows.

- Count windows: the time the window took to fill is not part of the latency.
- Duration windows close when the next record of the lane arrives, so the gap until then is.
  DQStream requires a `window_size` with them; the driver sets one that is never reached.
- Idle windows include `idle_timeout` and are reported apart.

### Sustainable throughput

Karimov, definition 5: the highest load a system handles without a continuously increasing
event-time latency. Throughput is what is taken in, not what is put out.

The paper starts very high and lowers the rate until the system keeps up, and gives no numeric
tolerance. We search by bisection, starting from the rate at which `dqstream` works through a
backlog, or from the ceiling of generator and broker if that is lower, until the bounds are 5%
apart. Each step lasts 60 s and stops early once 10 s of records are waiting. A rate is sustained
when, after warm-up:

- latency grows by less than 10 ms per second (slope of a fitted line),
- no more than 2 seconds of records are waiting at the end,
- the generator kept its schedule, no pipeline stopped, and every result was correct.

The three numbers are our choice. At the rate they accept, the median latency stays low while the
99th percentile varies between runs, which is said beside the
[figure](../benchmarks.md#sustainable-throughput).

### Cost and correctness

| Metric | Definition |
|---|---|
| Peak memory | Peak resident set of `dqstream` |
| CPU | CPU seconds per million records, and average cores in use |
| Correct results | Every expected window arrives with the expected `record_count`, `observed` and `malformed`; repeats are removed by [result ID](../contracts.md#result-id) |
| Detection delay | From the first record of an injected error to the first `failed` result observed |

### Runs

A run lasts 160 s, of which the first 25% is warm-up and is left out (Karimov). `--runs` repeats
it; a figure is then the median, with the lowest and highest beside it, and a published headline
figure has five runs. Latency is read from the monotonic clock that paces the generator, not from the wall
clock. A run is given up once 10 s of records are waiting, and then counts as not sustained. A
run in which the generator falls more than 1 s behind its schedule is
thrown away and repeated. In the search this also holds for a step: if a rate cannot be tried
because the generator falls behind again and again, the rate found is reported as *bounded by the
driver*.

## Scenarios

Run with `cargo xtask bench -- scenario <name>`. They are called scenarios because `profile` is
already the name of a [planned command](../projectplan.en.md#4-scope).

Unless said otherwise: 1 pipeline, 3 partitions, 5 fields, 1 KiB records, window of 1,000, a
`null_ratio` check on each field, one value in twenty null.

`--checks` changes the checks of every field: `all` adds `duplicate_ratio` to every field,
`text_pattern` to the two fields that hold text and `numeric_statistics` to the three that hold
numbers, and `duplicate_ratio`, `text_pattern` or `numeric_statistics` adds just that one. The
settings let the generated records pass, and a run is void if one of these checks does not pass
on a window, so that what is measured is the work of checking and not of reporting errors. Only
`null_ratio` is compared with what was sent. The report says which checks were used.

| Scenario | Load | Answers | From |
|---|---|---|---|
| `smoke` | 10,000/s, 1 min | Correct, and no memory regression? For CI | ours |
| `reference` | 100,000/s | The [plan's targets](../projectplan.en.md#7-memory-and-performance-targets) | ours |
| `soak` | 100,000/s, 10 min | Do they hold over a longer time? | ours |
| `catch-up` | 1.5 million waiting records; windows of 1,000 and 100,000 | How fast is a backlog worked off? | ours |
| `sustainable` | Search, then runs at 100% and at 90% of the rate found | Highest rate, and latency at and below it | Karimov, experiment 1 |
| `windows` | Windows of 1,000, 100,000 and 1 million records; of 8 s and 60 s | Does memory stay flat and latency hold? | Karimov, experiment 3 |
| `skew` | 12 partitions, every record in one | What does one busy lane cost? | Karimov, experiment 4 |
| `fluctuating` | 70%, then 23%, then 70% of the sustained rate | How does latency follow a changing load? | Karimov, experiment 5 |
| `overload` | 150%, then 50% | How long until the backlog is gone? | ours |
| `dense` | 8 pipelines, 12 partitions, 20 fields; search | The high density case | ours |
| `scaling` | The search on 2, 4 and 8 cores, with 4 pipelines of 8 partitions | What do more cores give? | Stream DaQ, section 5.1 |
| `replay` (not yet) | 100,000 to 500,000 records as fast as possible; time windows of 1, 5, 30 and 60 min | Total time and throughput on finite streams | Stream DaQ, section 5.1 |

`core` is not an end to end scenario: it measures the time per record of extraction and checks on
one thread without a broker, with `null_ratio` alone, with each other check added to it, and with
all of them (`./dqdev bench -- core`). It then measures `null_ratio` alone and all checks on five
more shapes of record (`tools/bench/src/shapes.rs`), because the reference record is the best
case for the JSON reader: dense numeric fields and unread nested or escaped values cost about
five times as much per record, 2.1 µs with all checks against 0.65 µs.

In `overload` and `fluctuating` the report includes the time series of latency, intake and
backlog (Karimov, experiments 7 and 8). Event-time against processing-time latency under
overload (experiment 6) needs direct mode.

`replay` reads a generated stream by default. Stream DaQ uses the
[Reddit comments of May 2015](https://www.kaggle.com/datasets/kaggle/reddit-comments-may-2015);
the data holds what people wrote, so it is neither committed nor downloaded by our tools. A file
the user has fetched can be given instead.

## Later: joins, sliding windows and clusters

The [plan](../projectplan.en.md#after-v01) keeps these for later quality rules, so their
experiments stay in this design. Each is run once DQStream has the feature.

| Experiment | From | What is run |
|---|---|---|
| Windowed join | Karimov, experiment 2 | Two streams with a known share of matching records, kept low so that results do not become the bottleneck: sustainable rate, latency at 100% and 90% |
| Sliding windows | Karimov, experiment 1 | A window of 8 s that moves every 4 s |
| Sliding windows, finite stream | Stream DaQ, section 5.1 | Windows of 5, 10 and 30 min that move by 50% and by 10% of their length |
| Cluster | Karimov, system setup | 2, 4 and 8 nodes: sustainable rate, latency, CPU and network per node |

For a join, the event time of a result is the latest event time among the matching records of both
streams, so definition 3 still holds.

So that these can be added without rebuilding it, the driver does not assume one input topic, one
`dqstream` process, or that a record is in only one window. A cluster run needs the clocks of the
driver machines in step, as in the paper.

Checks that look at one lane at a time split over a consumer group as they are, and windows of
partitions that move are dropped and built again; several instances have not been benchmarked.
Keys and joins across lanes need more design.

## Injected errors

Stream DaQ measures speed, not whether errors are found. The generator therefore injects errors
whose place it knows, modelled on the paper's motivating example. Errors that come in bursts over
time matter most; the paper points to the Icewafl stream polluter for this, which we have not
studied yet.

| Injected | Found by | Available |
|---|---|---|
| Burst of null or missing values | `null_ratio` | Now |
| Broken records | `records.malformed` | Now |
| Changed type or missing column | type/schema check | M3 |
| Values such as 0 or 999 outside the range | range and set check | M3 |
| Silence, lost records, a sudden rate change | volume and freshness check | M3 |
| Shifted distribution | PSI | M3 |
| Placeholder values, duplicates, out-of-order records | no planned check | — |

## Coverage of the Stream DaQ checks

Table 1 of the paper lists 6 checks on single records and 17 on windows.

| Stream DaQ check | DQStream |
|---|---|
| Missing stream elements | `null_ratio`, works |
| Schema validation, data type validation | Planned, M3 |
| Valid range, accepted value sets | Planned, M3 |
| Volume monitoring, stream freshness, dead stream | Planned, M3 |
| Distribution analysis | Planned as PSI, M3 |
| Pattern matching, row-wise conformance, value ordering, cross-interval validation | Not planned |
| Frozen stream, out-of-order arrival, element length, window statistics, placeholder consistency | Not planned; a fixed-size summary is enough |
| Distinct count, uniqueness, heavy hitters | Not planned; bounded memory needs approximate algorithms |
| Correlation analysis | Not planned; needs two fields in one check |
| Matching between streams | After v0.1, with joins |

The paper also describes checks against reference data, against a context that moves with the
stream, and per key. PSI baselines are a form of the first. The other two are not planned.
"Not planned" means outside the [v0.1 scope](../projectplan.en.md#4-scope) and not yet named for
later.

## Comparing with other tools

Because the driver only writes records and reads results, another tool can be measured the same
way behind a small adapter that reads the input topic and writes results in our format. First
candidates are those of the paper: Deequ on Spark, and Stream DaQ itself. A comparison is fair
only with the same topic, checks, windows, machine and limits, and is published with the adapter
and its settings. Figures from either paper are never put beside ours: the hardware and the work
differ.

## Targets

| Target | State |
|---|---|
| Every run checks its results against the generator | Done |
| Sustainable throughput, by Karimov's definition | Done |
| Event-time latency at 100% and 90% of it | Done |
| Processing-time latency in direct mode | Not done |
| Sustains the reference load of 100,000 records/s | See [benchmarks](../benchmarks.md) |
| Peak memory under 100 MB at the reference load | See [benchmarks](../benchmarks.md) |
| `smoke` in CI fails on a wrong result or more memory | Done, [below](#the-smoke-gate-in-ci) |
| Join, sliding window and cluster experiments | After v0.1 |

Latency has no numeric target until it has been measured once. CI judges correctness and memory
only; shared runners are too noisy for rates and latency.

### The smoke gate in CI

The `integration tests` job runs `smoke` after the integration tests, and fails if

- a result is wrong or a window's result is missing. Every window is checked, as in any run. If
  the engine falls more than 10 s behind (about 100,000 records waiting) the run is given up and
  fails too, because windows were left unchecked;
- `dqstream` reaches more resident memory than `--max-rss-mib` allows, counting the peak of the
  run (`VmHWM`).

What a record or a window costs in memory is checked apart from this run, by a
[test](../development.md#memory-held) that needs no broker.

Nothing else fails it: rate, latency and CPU are only reported. The limit is set once, in
[ci.yml](../../.github/workflows/ci.yml), and the reason for its value is in
[decisions](../decisions.md). The report is kept for five days as the `smoke-report` artifact of
the run. How to repeat it is in the [development guide](../development.md#the-smoke-benchmark-in-ci).

## Order of work

Each step is one pull request, after an issue. Steps 1 to 3 are done except direct mode.

1. Driver: schedule, expected results, event-time latency, CPU, JSON report; `smoke` and
   `reference`.
2. Search for the sustainable rate; `sustainable` and `scaling`.
3. `windows`, `skew`, `fluctuating`, `overload`, `dense` and direct mode.
4. `replay` and injected errors, growing with the M3 checks.
5. Adapters for other tools.
6. Join, sliding window and cluster scenarios, each with the feature it measures.
