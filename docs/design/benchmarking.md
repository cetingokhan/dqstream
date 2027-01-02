# Design: benchmarking

How to run the benchmarks, and what they measured, is in [benchmarks](../benchmarks.md). What this
page describes is built, except where it says otherwise: direct mode
([#73](https://github.com/cetingokhan/dqstream/issues/73)), and `replay` and injected errors
([#74](https://github.com/cetingokhan/dqstream/issues/74)).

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
   unchanged, and nothing it reports about itself is used. With `--metrics scraped` the driver
   reads its [metrics](../running.md#metrics) once a second, only to measure what serving them
   costs.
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
This differs from the paper, so:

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
event-time latency. Throughput counts the records taken in.

The paper starts very high and lowers the rate until the system keeps up, and gives no numeric
tolerance. We search by bisection, starting from the rate at which `dqstream` works through a
backlog, or from the ceiling of generator and broker if that is lower, until the bounds are 5%
apart. Each step lasts 60 s and stops early once 10 s of records are waiting. A rate is sustained
when, after warm-up:

- latency grows by less than 10 ms per second (slope of a fitted line),
- no more than 2 seconds of records are waiting at the end,
- the generator kept its schedule, no pipeline stopped, and every result was correct.

The three limits are choices of this design. At the rate they accept, the median latency stays low while the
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

Run with `cargo xtask bench -- scenario <name>`. `dqstream profile` is something
else: a [command](../running.md#proposing-a-pipeline) that samples a stream.

Unless said otherwise: 1 pipeline, 3 partitions, 5 fields, 1 KiB records, window of 1,000, a
`null_ratio` check on each field, one value in twenty null.

`--checks` changes the checks of every field: `all` adds `duplicate_ratio` to every field,
`text_pattern` to the two fields that hold text, `numeric_statistics` to the three that hold
numbers, `value_type` to every field, and `schema_drift` to the object that holds them. The name of
a check adds just that one. The settings let the generated records pass, and a run is void if one of
these checks does not pass on a window, so the figures leave out the work of reporting errors. The
observed values are compared with what was sent, except those of `numeric_statistics` and
`psi_drift`. The report says which checks were used. Until 2026-12-27 `all` was without the two
checks of the schema.

| Scenario | Load | Answers | From |
|---|---|---|---|
| `smoke` | 10,000/s, 1 min | Correct, and no memory regression? For CI | DQStream |
| `reference` | 100,000/s | The [plan's targets](../projectplan.en.md#7-memory-and-performance-targets) | DQStream |
| `soak` | 100,000/s, 10 min | Do they hold over a longer time? | DQStream |
| `catch-up` | 1.5 million waiting records; windows of 1,000 and 100,000 | How fast is a backlog worked off? | DQStream |
| `sustainable` | Search, then runs at 100% and at 90% of the rate found | Highest rate, and latency at and below it | Karimov, experiment 1 |
| `windows` | Windows of 1,000, 100,000 and 1 million records; of 8 s and 60 s | Does memory stay flat and latency hold? | Karimov, experiment 3 |
| `skew` | 12 partitions, every record in one | What does one busy lane cost? | Karimov, experiment 4 |
| `fluctuating` | 70%, then 23%, then 70% of the sustained rate | How does latency follow a changing load? | Karimov, experiment 5 |
| `overload` | 150%, then 50% | How long until the backlog is gone? | DQStream |
| `dense` | 8 pipelines, 12 partitions, 20 fields; search | The high density case | DQStream |
| `scaling` | The search on 2, 4 and 8 cores, with 4 pipelines of 8 partitions | What do more cores give? | Stream DaQ, section 5.1 |
| `replay` (not yet) | 100,000 to 500,000 records as fast as possible; time windows of 1, 5, 30 and 60 min | Total time and throughput on finite streams | Stream DaQ, section 5.1 |

`core` is not an end to end scenario: it measures the time per record of extraction and checks on
one thread without a broker, with `null_ratio` alone, with each other check added to it, and with
all of them (`./dqdev bench -- core`). It then measures `null_ratio` alone and all checks on five
more shapes of record (`tools/bench/src/shapes.rs`), because the reference record is the best
case for the JSON reader: dense numeric fields and unread nested or escaped values cost
several times as much per record; the figures are in
[benchmarks](../benchmarks.md#backlog-and-single-thread).

In `overload` and `fluctuating` the report includes the time series of latency, intake and
backlog (Karimov, experiments 7 and 8). Event-time against processing-time latency under
overload (experiment 6) needs direct mode.

`replay` reads a generated stream by default. Stream DaQ uses the
[Reddit comments of May 2015](https://www.kaggle.com/datasets/kaggle/reddit-comments-may-2015);
the data holds what people wrote, so it is neither committed nor downloaded by the tools here. A file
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

Not built yet ([#74](https://github.com/cetingokhan/dqstream/issues/74)). Stream DaQ measures speed,
not whether errors are found. The generator will therefore inject errors whose place it knows,
modelled on the paper's motivating example. Errors that come in bursts over time matter most; the
paper points to the Icewafl stream polluter for this.

| Injected | Found by | Check exists |
|---|---|---|
| Burst of null or missing values | `null_ratio` | Yes |
| Broken records | `records.malformed` | Yes |
| Changed type or missing column | `value_type`, `schema_drift` | Yes |
| Values such as 0 or 999 outside the range | range and set check | Planned |
| Silence, lost records, a sudden rate change | volume and freshness check | Planned |
| Shifted distribution | `psi_drift` | Yes, for numeric fields |
| Duplicates | `duplicate_ratio` | Yes |
| Placeholder values, out-of-order records | no planned check | — |

## Comparing with other tools

Because the driver only writes records and reads results, another tool can be measured the same
way behind a small adapter that reads the input topic and writes results in the format of DQStream. The
adapters are in [`tools/compare`](https://github.com/cetingokhan/dqstream/tree/main/tools/compare):
Deequ on Spark and Stream DaQ, the candidates of the paper, and Flink and Arroyo, which are stream
processors like the engine of DQStream. The results are in the [comparison](../comparison.md).

A comparison is fair only with the same topic, checks, windows, machine and limits, and is
published with the adapter and its settings. What this means for the driver:

- `--checks compared` puts a limit on every statistic, so that every tool computes all of them, and
  the driver checks each result.
- The limits are a control group with processors and memory of its own. Memory is the sum of the
  proportional set sizes of all processes in it, because some tools are several processes.
- Windows are a duration of event time, which all tools have; windows of a number of records are not.
- Every paced run starts with 45 s at 5,000 records per second, which are left out of the figures
  except the peak memory. Tools that compile while they run would otherwise be measured doing that.
- The search for the sustainable rate starts from a bound given with `--most`: 1.5 times the rate
  that the load test refused. A backlog that fits the broker is too short to show what a tool sustains.

Figures from either paper are never put beside those of DQStream: the hardware and the work differ.

## Targets

| Target | State |
|---|---|
| Every run checks its results against the generator | Done |
| Sustainable throughput, by Karimov's definition | Done |
| Event-time latency at 100% and 90% of it | Done |
| Sustains the reference load of 100,000 records/s | See [benchmarks](../benchmarks.md) |
| Peak memory under 100 MB at the reference load | See [benchmarks](../benchmarks.md) |
| `smoke` in CI fails on a wrong result or more memory | Done, [below](#the-smoke-gate-in-ci) |

Latency has no numeric target. CI judges correctness and memory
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
