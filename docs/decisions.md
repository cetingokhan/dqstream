# Comparisons and decisions

A record of every comparison made to choose between libraries, approaches or pieces of code:
what was compared, why, how it was judged and what won. Newest first. The figures and the outcome of
an entry stay as they are; when a later comparison overturns one, add a new entry and link the old
one.

How and when to add an entry is in the [project standards](standards.md#comparisons-and-decisions).

## Template

```markdown
### <Subject>: <option A> vs <option B>

- **Date and version:** YYYY-MM-DD, `x.y.z` at commit `abc1234` (and the pull request or issue)
- **Goal:** why the comparison was made, in one sentence.
- **Options:** what was compared.
- **Metrics:** what was measured or judged, e.g. ns per record, peak memory, allocations,
  correctness, maintenance, license.
- **Benchmark:** the tool and command or scenario, e.g. `./dqdev bench -- core`, Criterion,
  a throwaway microbenchmark; "none" if judged without one. Include the machine.
- **Result:** at most five sentences, with the key numbers.
- **Chosen:** the winner, and why in one line.
```

## Entries

### Several workers on four cores: 1 to 6 workers, Tokio threads and allocators at a steady rate

- **Date and version:** 2027-01-02, `0.1.0-rc.3` at commit `7cf7259` of the branch of issue
  [#203](https://github.com/cetingokhan/dqstream/issues/203) (also [#201](https://github.com/cetingokhan/dqstream/issues/201)
  and [#205](https://github.com/cetingokhan/dqstream/issues/205))
- **Goal:** to see whether the chosen design carries 700,000 records/s on four cores before it is
  merged, and whether anything around it still makes it cheaper.
- **Options:** 1, 2, 3, 4 and 6 workers on 3, 4 and 12 partitions; with 3 workers also 2 and 3 Tokio
  threads instead of 4, and jemalloc 5 and mimalloc 3 preloaded instead of the system allocator.
- **Metrics:** whether the rate is sustained, latency, peak memory and processor time.
- **Benchmark:** the `load` scenario with `--checks compared`, 60 s a step, windows of 1 s, with a
  temporary setting for the workers. Engine on 4 cores, Kafka 3.9.0 with its data in memory on 7 and
  the generator on 5 others of an Intel Xeon 8452Y. Five runs of 3 workers at 700,000, one or two of
  the rest.
- **Result:** 3 workers sustained 700,000 records/s in five of five runs, with a median of 8 ms, a 99th
  percentile of 12 to 17 ms, 26 to 28 MiB and 1.65 to 1.76 cores, and 1,000,000 in one run with 2.4
  cores; one worker did not sustain 500,000. The other numbers of workers sustained 700,000 as well,
  2 of them on 3 partitions with a 99th percentile of 82 ms. At 800,000, fewer threads or another
  allocator took 1.90 to 1.95 cores against 1.96 to 2.04, which is about what runs of the same
  settings differ by, and jemalloc and mimalloc more memory (36 and 53 MiB against 28 to 41). With a
  delay of 0.5 ms on the network (`tc netem`), 3 workers on 12 partitions sustained 700,000, but on 3
  partitions 300,000 and not 500,000, and one worker not 300,000, neither before this change.
- **Chosen:** the design as it is, with the default threads and the system allocator.

### Required sinks of several workers: one task that publishes for all vs a producer each, one shared or a lock

- **Date and version:** 2027-01-01, `0.1.0-rc.3` at commit `9d1f9c8` (issue [#203](https://github.com/cetingokhan/dqstream/issues/203))
- **Goal:** to choose how the workers of a pipeline reach its required sinks: the highest rate first,
  then the least memory and processor time.
- **Options:** (a) one sink behind a lock that is held for a publish; (b) a sink, and so a Kafka
  producer, for each worker; (c) a sink for each worker on one Kafka producer or HTTP client; (d) one
  task that owns the sinks, is handed the results over a bounded queue and publishes together what
  waits. (b) and (c) need a new method of `Output`, and a file cannot do either.
- **Metrics:** records per second, peak memory and processor time while working off a backlog, and
  the latency at 300,000 records/s.
- **Benchmark:** a throwaway prototype; 5.4 million records of 1 KiB, five fields with every check
  that suits them. Engine on 6 cores and Kafka 3.9.0, its data in memory, on 6 others of an Intel
  Xeon 8452Y; an HTTP server that answers after 5 ms. Three or five runs in alternation, medians.
- **Result:** the rates are in the table; with one worker, publishing in a task of its own costs
  nothing (442,000 against 443,000 records/s). With windows of 300 or 1,000 records (d) is the
  fastest or within the noise of it, and with 100 it is 11 to 20% slower than (b), probably because
  one task writes all the results. Memory is level except with windows of 100, where the lock peaks at
  119 MiB against 84 to 90 with 3 workers, and (d) at 166 against 140 for (b) with 6; processor time
  for each record is the same within 5%. The latency with three workers is the same for all, a median
  of 6 ms and a 99th percentile of 9 to 10. With a round trip of 0.5 ms (`tc netem`) the runs vary
  by up to a factor of two, and only the lock is clearly slower.
- **Chosen:** (d): the fastest or level at the usual window sizes, for every sink and without a change
  to the SDK. It replaces (c) for Kafka and (a) for the rest, which the
  [earlier entry](#required-sinks-of-several-workers-one-behind-a-lock-vs-a-producer-each-vs-one-producer-without-a-lock)
  chose without having tried (d). A sink for each worker stays possible where small windows make it
  worth it.

| Thousand records/s | (a) lock | (b) each | (c) shared | (d) one task |
|---|---|---|---|---|
| Kafka, 3 workers, 3 partitions, windows of 1,000 | 535 | 1,276 | 1,158 | 1,333 |
| Kafka, 6 workers, 12 partitions, windows of 1,000 | 540 | 1,808 | 1,771 | 1,783 |
| Kafka, 6 workers, 12 partitions, windows of 300 | not measured | 1,582 | 1,585 | 1,628 |
| Kafka, 3 workers, 3 partitions, windows of 100 | 482 | 904 | 810 | 725 |
| Kafka, 6 workers, 12 partitions, windows of 100 | not measured | 1,228 | 1,157 | 1,098 |
| File, 3 workers, windows of 1,000 | 574 | not possible | not possible | 1,235 |
| HTTP, 3 workers, windows of 1,000 | 437 | not measured | 930 | 1,073 |
| HTTP, 3 workers, windows of 100 | not measured | not measured | 418 | 335 |

### Read-ahead of several Kafka consumers: divided vs a fixed size, and a wait of 10 ms vs 1 ms

- **Date and version:** 2026-12-31, `0.1.0-rc.3` at commit `ef1ada6` (issue [#202](https://github.com/cetingokhan/dqstream/issues/202))
- **Goal:** to choose how much each worker of a pipeline reads ahead, and how long it waits once that
  is reached (`fetch.queue.backoff.ms`, 10 ms until now): the highest rate first, then the least
  memory.
- **Options:** (a) the 16 MiB of one consumer divided by the number of workers, at least 8 MiB each,
  10 ms; (b) the same, at least 4 MiB each, 1 ms; (c) 4 MiB for every consumer, also a single one,
  1 ms. With 4 MiB, `fetch.max.bytes` was measured both left to the client, which lowers it to 4
  MiB, and set to 16 MiB. Dividing without a least size, or with 4 MiB and 10 ms, was dropped after
  an earlier series on an Apple M2 Pro: six workers on 12 partitions read 1.94 (2.7 MiB) and 2.97
  million records/s (4 MiB) against 3.26 million with 8 MiB.
- **Metrics:** records per second and peak memory while working off a backlog, and how far the
  partitions drift apart.
- **Benchmark:** a throwaway prototype with one Kafka producer for all workers; 2 or 4 million records
  of 1 KiB, five fields with four checks each, windows of 1,000 records. Engine on 8 cores and Kafka
  3.9.0, its data in memory, on 8 others of an Intel Xeon 8452Y; three or five runs in alternation,
  medians. Without a delay between them, and with a round trip of 0.5 ms (`tc netem`).
- **Result:** from 12 partitions, (a) and (b) are equally fast within the noise: 1.19 and 1.14
  million records/s with 3 workers, at 75 and 77 MiB, and 2.12 and 2.14 million with 6, at 111 and
  82 MiB; with the delay 0.97 million both with 3, and 1.76 and 1.75 million with 6. (c) does as
  well without a delay, but with it one worker reads 241,000 instead of 324,000 records/s and two
  read 544,000 instead of 641,000, because less is read ahead than one fetch brings (1 MiB for each
  partition); 8 MiB for one worker still reads only 279,000. With `fetch.max.bytes` at 4 MiB, the 12
  partitions of one worker drift 295,000 records apart on average, with 16 MiB 2,000. For one worker
  with 16 MiB, waiting 1 or 10 ms makes no difference in speed, memory or processor time.
- **Chosen:** (b), with `fetch.max.bytes` set to 16 MiB. A worker's share shrinks with its
  partitions, so it stays above what a fetch brings up to 16 partitions in all, and the short wait
  makes 4 MiB enough. A single worker keeps 16 MiB and 10 ms: asking more often gains it nothing.

### Required sinks of several workers: one behind a lock vs a producer each vs one producer without a lock

- **Date and version:** 2026-12-31, `0.1.0-rc.3` at commit `ef1ada6` (issues [#202](https://github.com/cetingokhan/dqstream/issues/202)
  and [#203](https://github.com/cetingokhan/dqstream/issues/203))
- **Goal:** to see what it costs if the workers of a pipeline share its sink, before #203 is built.
- **Options:** (a) one sink behind a lock that is held for a publish; (b) a sink, and so a Kafka
  producer, for each worker; (c) a sink for each worker, all with one Kafka producer.
- **Metrics:** records per second and peak memory while working off a backlog.
- **Benchmark:** the prototype above, with 8 million records in 3 partitions, 3 workers with 5.3 MiB
  of read-ahead each and a wait of 10 ms; engine on 4 cores and Kafka on 8 others of an Apple M2
  Pro, in Docker; three runs of (a) and (b), four of (c), medians.
- **Result:** (a) read 0.93 million records/s, (b) 1.78 and (c) 1.74 million, against 0.83 million
  with one worker. Memory was 50, 47 and 47 MiB. The lock is held while the broker confirms the
  results, so the workers wait for each other. The difference between (b) and (c) is within the noise.
- **Chosen:** (c) for Kafka, to be built with #203: as fast as (b), with one connection. A sink that
  cannot be shared this way, such as a file, still needs (a).

### Several workers for one pipeline: a consumer each vs one consumer vs a thread each

- **Date and version:** 2026-12-31, `0.1.0-rc.3` at commit `ef1ada6` (issues [#201](https://github.com/cetingokhan/dqstream/issues/201)
  and [#202](https://github.com/cetingokhan/dqstream/issues/202))
- **Goal:** to let one pipeline use several cores: the highest rate first, then the least memory.
- **Options:** (a) a consumer of the same group, windows and a Tokio task for each worker, as
  DataFusion runs a task for each partition of its input; (b) the same, with a thread and a runtime
  for each worker, as the shards of the Apache Iggy server have, but without pinning them to cores;
  (c) one consumer, with a queue and a task for each partition. Handing records from one task to
  others, as DataFusion does to repartition, was left out: windows belong to a partition already, and
  records would be copied.
- **Metrics:** records per second, peak memory and processor time per record on a backlog.
- **Benchmark:** the prototype of the entry above, 3 workers, three runs of (a) and (b), four of (c),
  medians.
- **Result:** one worker read 0.83 million records/s at 45 MiB; (a) read 1.78 million at 47 MiB, (b)
  1.82 million at 46 MiB and (c) 1.10 million at 32 MiB. The runs of (b) spread from 1.49 to 1.88
  million, so it is not faster than (a). (c) also took the most processor time, 2.7 µs for each record
  against 1.9. On the server of the entry on read-ahead, with the settings chosen there, (a) read 1.18
  million from 3 partitions with 3 workers, at 50 MiB, against 0.45 million at 48 MiB with one.
- **Chosen:** (a): two to three times as fast as one worker for about the same memory, and the loop of
  a pipeline stays as it is.

### Metrics for Prometheus: not set vs set vs set and scraped

- **Date and version:** 2026-12-30, `0.1.0-rc.3` on top of commit `ef1ada6` (issue [#50](https://github.com/cetingokhan/dqstream/issues/50))
- **Goal:** to find out what serving [metrics](running.md#metrics) costs a pipeline.
- **Options:** `main`; the change with `metrics_address` not set; set and never scraped; set and
  scraped once a second.
- **Metrics:** CPU seconds per million records, latency, peak memory; size of the release binary.
  Not measured: the catch-up rate, more than one pipeline, and a scraper that is slow or stops.
- **Benchmark:** `./dqdev bench -- scenario reference --runs 2 --keep-gib 4`, with `--metrics on`
  and `--metrics scraped` for the last two; the four in turn, four times, so 8 runs each. Once
  each, not set and scraped: `scenario skew --checks all` (12 partitions) and
  `scenario reference --window-records 10 --load 20000 --runs 3` (20 times the windows). Docker
  Desktop (WSL2) on Windows, 20 cores, broker, driver and engine on one machine. Every one of
  the 164 scrapes of each scraped run was answered.
- **Result:** CPU seconds per million records, median of 8 runs (lowest to highest): `main` 1.70
  (1.52 to 1.75), not set 1.76 (1.49 to 1.81), set 1.75 (1.63 to 1.78), scraped 1.78 (1.60 to
  1.82); the same code measured 12% lower two hours before, so this machine cannot show a
  difference under about a tenth, and none was found. p99 was 7 ms in all four, the largest
  latency 9 to 68 ms with no order among them, and peak memory 15 to 16 MiB. With windows of 10
  records, where a window costs most, scraped took 12.4 (12.1 to 12.8) against 11.6 (10.4 to
  11.7) not set, 7% more over 3 runs. With 12 partitions and every check the text was 53 KiB
  and peak memory 30 MiB against 26 MiB, in one run each. The binary grows by 119,048 bytes
  (17,633,752 to 17,752,800), 97,568 stripped.
- **Chosen:** the setting stays off unless given, as for the health probes: it opens a port
  without authentication. Its cost is a few MiB with many series and some CPU time with very
  small windows.

### Text of the metrics: written by the engine vs a metrics library

- **Date and version:** 2026-12-30, `0.1.0-rc.3` on top of commit `ef1ada6` (issue [#50](https://github.com/cetingokhan/dqstream/issues/50))
- **Goal:** to serve the Prometheus text format without making the binary or the list of
  dependencies larger than the feature needs.
- **Options:** writing the text and answering the one request in the engine, as the health
  probes do; the `prometheus` or `metrics` crates with an HTTP server, which were
  judged and not built.
- **Metrics:** new dependencies, what is formatted while a pipeline runs, control over memory.
- **Benchmark:** none; `promtool check metrics` of Prometheus 3.5.0 accepts what the engine
  writes for a pipeline with escaped label values.
- **Result:** the format is lines of a name, labels and a number, and 15 names are served. Written
  by the engine, the labels that come from the configuration are formatted once at start, a
  pipeline only adds to numbers, and every copy of the text is counted in the memory budget. A library would add
  dependencies and its own registry, whose memory the budget could not count.
- **Chosen:** written by the engine, with no new dependency.

### Comparing the keys of an object with a list: expected order and a hash table vs other searches

- **Date and version:** 2026-12-26, `0.1.0-rc.2` at commit `a541ee0` (issues [#221](https://github.com/cetingokhan/dqstream/issues/221)
  and [#30](https://github.com/cetingokhan/dqstream/issues/30))
- **Goal:** to find missing and unexpected fields of an object in the parse that happens anyway, at
  the least cost for each record.
- **Options:** (a) the scan and bisection the extractor has; (b) a hash table with a cheap hash;
  (c) expecting the key that followed last time, then (a); (d) the same, then (b). Outside the
  processor also a prefilter by length and first bytes, the hash table of the standard library, a
  perfect hash and a fingerprint of the key set.
- **Metrics:** ns per record with and without the check, allocations, memory of a window, and
  the same result as a document tree.
- **Benchmark:** a prototype in the development container on an Apple M2 Pro, 1 KB records with 5, 20
  and 100 keys, 4 rounds in alternation; for pipelines without the check, `dqstream_bench core` on
  an x86-64 server, 3 starts of each version. Tables and commands are in the [design](design/schema-checks.md#measurements).
- **Result:** with 100 keys that match the list, a record took 4,725 ns with (a), 2,986 with (b),
  2,592 with (c) and 2,597 with (d); with 100 new keys 4,363, 3,068, 4,359 and 3,070. The final form of
  (d) adds 38, 47 and 134 ns to a matching record with 5, 20 and 100 keys, and allocates nothing for a
  record. It agreed with the document tree on 20,000 random documents. Pipelines without the check are as
  fast as before: the finished code was between 1.0% faster and 1.3% slower on an x86-64 server, both
  versions built with the same alignment. A check of the type of one field needs none of this and
  costs about 12 ns for each field.
- **Chosen:** (d): the only one that is at or near the best for every kind of record.

### Watching the keys of an object: inside the parse loop vs a loop of its own

- **Date and version:** 2026-12-26, `0.1.0-rc.2` at commit `a541ee0` (issue [#221](https://github.com/cetingokhan/dqstream/issues/221))
- **Goal:** to compare the keys of an object without slowing down pipelines that do not ask for it.
- **Options:** (a) a separate loop for objects that are watched; (b) two versions of the loop, chosen
  when compiling (a const generic); (c) one loop, with the comparison in the node of the object
  and behind a function that is not inlined.
- **Metrics:** ns per record of pipelines without the check.
- **Benchmark:** `dqstream_bench core` with a prototype of each, in the development container on an
  Apple M2 Pro, versions in alternation.
- **Result:** (a) made the reference record 7% and dense records 10% slower, (b) dense records 17% to
  24%. (c) avoids most of that; the finished code was between 1.0% faster and 1.3% slower on an x86-64
  server, both versions built with the same alignment. More is in the [design](design/schema-checks.md#measurements).
- **Chosen:** (c): the only one that costs pipelines without the check nearly nothing.

### Where the search for the sustainable rate starts: a backlog vs the load test

- **Date and version:** 2026-12-24, `0.1.0-rc.1` at commit `edec37b` (issue [#75](https://github.com/cetingokhan/dqstream/issues/75))
- **Goal:** to find the highest rate of other tools without underrating them.
- **Options:** (a) the search starts from 1.5 times what the tool reaches on a backlog of 3 million
  records, or from what generator and broker carry in a burst; (b) it starts from 1.5 times the step
  that the load test refused, or from 1.2 million if it refused none.
- **Metrics:** whether the rate found agrees with the load test.
- **Benchmark:** `sustainable` in `./dqdev compare`, on the server of the [comparison](comparison.md).
- **Result:** with (a), Arroyo was searched below 464,000 records per second and ended at 449,000,
  although it sustained 1,000,000 in the load test. With (b) it ended at 961,000. DQStream ended at
  527,000 with (a) and 520,000 with (b).
- **Chosen:** (b) for comparisons, with `--most`; (a) stays the default for DQStream alone, where the
  backlog is not the limit.

### Settings of the tools in the comparison: Deequ and Stream DaQ

- **Date and version:** 2026-12-24, `0.1.0-rc.1` at commit `edec37b` (issue [#75](https://github.com/cetingokhan/dqstream/issues/75))
- **Goal:** to measure each tool with the settings that suit it best.
- **Options:** Deequ: a batch every 500 or 1,000 ms; with and without 60 s of warm-up. Stream DaQ:
  200, 500 or 1,000 ms of waiting for late records.
- **Metrics:** the highest step of the load test with only right results.
- **Benchmark:** `load` in `./dqdev compare`, on the server of the [comparison](comparison.md).
- **Result:** Deequ sustained 50,000 records per second with 1,000 ms and 25,000 with 500 ms;
  without warm-up it did not keep up with 10,000. Stream DaQ sustained 25,000 with 200 ms and with
  500 ms, but 200 ms gave a wrong result at 50,000; with 1,000 ms the last window never closed.
- **Chosen:** Deequ: 1,000 ms, warm-up. Stream DaQ: 500 ms.

### Checks of several fields in the path of a record: inlined vs a function of their own

- **Date and version:** 2026-12-23, `0.1.0-rc.1` at commit `5aee30a`, compared with `3c45ca6` (before
  the checks of several fields, [#193](https://github.com/cetingokhan/dqstream/pull/193))
- **Goal:** to find why each record took longer in the container after #193, also without such a check.
- **Options:** (a) `observe_records` as the compiler places it, inside `Processor::add`; (b) the same
  function with `#[inline(never)]`; (c) as (b), and the paths of unreadable and rewound records in
  functions of their own as well.
- **Metrics:** ns per record.
- **Benchmark:** `dqstream_bench core` in the development container on an Apple M2 Pro. `null_ratio`
  alone: 12 starts of each version in alternation, (c) 2. The other rows: 1 or 2 starts, without
  one start of (b) in which every row was a tenth slower and which did not repeat.
- **Result:** `null_ratio` alone took 344 to 346 ns before #193, 380 to 384 ns with (a), 346 to 351
  ns with (b), and 348 ns with (c). Four checks took 656, 715 and 657 ns, and a rule over three
  fields 447 ns with (a) and 418 ns with (b). Records with many small numbers stay 4% slower than
  before with (b), 1,905 against 1,834 ns. The same comparison on macOS, without a container, showed
  1% to 2%, so it is the container that has to be measured.
- **Chosen:** (b).

### Values handed to a rule: an array of 16 vs one of 4 where that is enough

- **Date and version:** 2026-12-23, `0.1.0-rc.1` at commit `0f6550b`
- **Goal:** to find out whether clearing 16 values of 32 bytes for every record slows rules down.
- **Options:** (a) one array of 16 values, the most a record can have; (b) an array of 4 for records
  of up to 4 fields, and of 16 for others.
- **Metrics:** ns per record.
- **Benchmark:** the `null_ratio + rule` row of `core` in `dqstream_bench`, a rule over three fields;
  Apple M2 Pro, without a container, two rounds in alternation of 5 runs each.
- **Result:** 405 and 408 ns per record with (a), 408 and 408 ns with (b).
- **Chosen:** (a): (b) is more code for no gain.

### Where `dqstream profile` gets its proposals: the engine vs the checks themselves vs a tool of its own

- **Date and version:** 2026-12-23, `0.1.0-rc.1` at commit `2677766` (issue [#36](https://github.com/cetingokhan/dqstream/issues/36))
- **Goal:** proposing checks for a stream, without the engine depending on a provider.
- **Options:** (a) the engine samples the stream, names the kinds it knows of as text, leaves out
  those that are not compiled in, and builds the proposal as `dqstream check` would before
  writing it; (b) an interface in the SDK by which every check proposes settings from a sample;
  (c) a program of its own that depends on the providers.
- **Metrics:** what an author of a check has to do, whether a custom build has the command, and
  whether a proposal can be refused later.
- **Benchmark:** none; the command is not on the path of a record.
- **Result:** (b) would add to the public interface for three built-in checks, before anyone else has asked
  for it. (c) does not know the providers of a custom build. With (a), a renamed setting
  of a check shows only when the proposal is built, which a test does.
- **Chosen:** (a). (b) can follow when a provider needs it.

### Rules over several fields: CEL vs a small language of our own vs comparisons as YAML keys

- **Date and version:** 2026-12-23, `0.1.0-rc.1` at commit `2677766` (issues [#81](https://github.com/cetingokhan/dqstream/issues/81), [#82](https://github.com/cetingokhan/dqstream/issues/82) and [#94](https://github.com/cetingokhan/dqstream/issues/94))
- **Goal:** how a user writes a condition over several fields of a record in the pipeline file.
- **Options:** (a) the Common Expression Language through the `cel` crate 0.16.1; (b) expressions in
  a small language of our own, with the syntax of CEL where both have the same thing; (c) no
  expressions, but keys such as `left`, `operator` and `right`, with expressions later.
- **Metrics:** cost and allocations per record, size of the binary, numbers in JSON, and how many
  ways to write a rule there will be.
- **Benchmark:** a throwaway program, release build on an Apple M2 Pro, best of 5 runs of 2,000,000
  records, with a prototype of (b): `currency == "EUR" && amount > 0`, and a margin around an average.
- **Result:** The condition took 289 ns and 9 allocations with (a), and 17 ns and none with (b); the
  margin 507 ns and 15 against 24 ns and none. (a) made the program 4.9 MB instead of 0.4 MB. It
  refuses to subtract a whole number from one with a fraction, while a JSON producer writes `5`
  and `5.0` for the same field. (c) costs as little as (b), but would leave two ways to write
  the same rule once expressions come.
- **Chosen:** (b), in the standard provider since it adds no dependency: (a) breaks the rule that a
  record allocates nothing, and (c) would be replaced.

### Checks of several fields: a trait of their own vs more fields in `Check`

- **Date and version:** 2026-12-23, `0.1.0-rc.1` at commit `2677766` (issue [#81](https://github.com/cetingokhan/dqstream/issues/81))
- **Goal:** how a check gets several fields of a record.
- **Options:** (a) a trait `RecordCheck`, registered with the names of the fields; (b) `Check` gets a
  list of values, with one entry for the checks of a single field.
- **Metrics:** effect on existing checks and on the path every record takes, and what an author sees.
- **Benchmark:** none.
- **Result:** With (b) every check of a single field would have to take its value out of a list and
  say what it does with more than one, and its registration would get names it has no use for.
  With (a) the code that checks single fields stays as it is, at the price of a second trait
  that looks much the same.
- **Chosen:** (a): what most checks are written against stays the simpler of the two.

### Memory budget: an estimate checked at start vs a warning only vs a limit enforced while running

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `9022556` (issue [#41](https://github.com/cetingokhan/dqstream/issues/41))
- **Goal:** what a configured memory budget does, when what is read and how many partitions there
  are is not known at start.
- **Options:** (a) add up the most the settings can need and refuse to start if one partition for
  each pipeline does not fit, warning later if more partitions are read; (b) the same sum, only
  warned about; (c) a shared counter that checks reserve from while running, degrading results
  when it is used up.
- **Metrics:** what can be promised, what a provider has to do, and the change to results.
- **Benchmark:** the bytes held by the built-in checks and the processor are compared with their
  bounds in `bin/dqstream/tests/memory.rs`. For the whole process: the `catch-up` scenario of
  `dqstream_bench`, release build in Docker on an Apple M2 Pro, windows of 1,000, one run each, with
  its 3 partitions and, changed for the run, 24. Peaks and estimates: 43 and about 67 MiB (3
  partitions, `--checks all`), 54 and about 272 MiB (24, the same), 64 and about 74 MiB (24,
  `null_ratio`). Without the allowance of 0.5 MiB for each partition of the Kafka source, the
  last estimate was 62 MiB, below the peak.
- **Result:** (c) is the only one that limits anything, but every provider would have to reserve,
  and a check that is refused memory would give another verdict for the same records. (b) lets a
  process start that the user said must not need that much. (a) and (b) need one optional method
  of checks, sources and outputs, and nothing per record.
- **Chosen:** (a): a budget that someone sets is meant to stop what cannot fit; the documentation
  says that it is an estimate and limits nothing.

### HTTP client of the `http` sink and notifier: hyper vs reqwest vs ureq

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `9022556` (issue [#29](https://github.com/cetingokhan/dqstream/issues/29))
- **Goal:** choose how the standard provider speaks HTTP and TLS.
- **Options:** (a) `hyper`, `hyper-util` and `hyper-openssl`; (b) `hyper` and `hyper-rustls` with
  `ring`; (c) `reqwest` with `native-tls`; (d) `reqwest` with `rustls`; (e) `ureq` with
  `native-tls`, which blocks its thread.
- **Metrics:** crates that are not in the binary's tree of today (`cargo tree`, Linux x86_64,
  normal and build dependencies), licenses against `deny.toml` (`cargo deny check licenses`),
  and whether calls can be cancelled, as the `Output` trait asks.
- **Benchmark:** none; request speed was not compared.
- **Result:** New crates: (a) 27, (b) 23, (c) 56, (d) 60, (e) 20. (b) and (d) need `ISC` or
  other licenses that are not on the list, through `ring`, `rustls-webpki` or `aws-lc`, and (e)
  needs that of `webpki-root-certs` and would take a thread for each call. (a) and (c) pass, and
  use the OpenSSL that is already built in for Kafka; (c) adds URL and Unicode handling that
  nothing here needs.
- **Chosen:** (a): no new license or TLS library, and a pooled, cancellable client with less than
  half the new crates of (c).

### Reading the pipeline file: `yaml_serde` vs `oneyaml` vs `serde-saphyr`

- **Date and version:** 2026-12-22, `0.1.0-rc.1`, issue [#135](https://github.com/cetingokhan/dqstream/issues/135), which has the full comparison
- **Goal:** replace `yaml_serde`, which depends on C transpiled to unsafe Rust, before the pipeline file format is relied on.
- **Options:** `yaml_serde` 0.10, `oneyaml` 1.2.0 and `serde-saphyr`.
- **Metrics:** change to the code, `unsafe` in the YAML path, what 26 cases read as, hostile input,
  parse time and peak memory, build time and size, fuzzing, maintenance.
- **Benchmark:** the three libraries from the same code base, on a file of 10,000 pipelines (1.8 MB);
  300 s of the `configuration` fuzz target each. Commit and machine were not recorded.
- **Result:** `oneyaml` and `serde-saphyr` refused all hostile input early, while `yaml_serde`
  accepted a 100 MiB scalar and a map of 1,000,000 keys (339 and 617 MB peak). `oneyaml` took 61 and
  53 ms to parse (generic, typed) against 79 and 54 for `yaml_serde` and 125 and 100 for
  `serde-saphyr`, and its own crates forbid `unsafe`. It changed 14 files (+139/-86) against +484/-121
  and a value tree of our own for `serde-saphyr`, and read 26 cases as `yaml_serde` did except for
  five rare differences. It is a young library, which is why its version is pinned.
- **Chosen:** `oneyaml`, pinned, for no `unsafe` in the YAML path, bounded memory and the small change.

### Lane lookup per record: `BTreeMap` entry vs last-lane cache over a sorted vector

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `e94a951`
- **Goal:** Kafka hands over the records of one partition in a row, so see whether remembering the
  last lane saves enough of the `BTreeMap` lookup that every record makes in `Processor::add`.
- **Options:** (a) `BTreeMap<u32, Lane>` and one `entry` call per record (current); (b) the lanes in
  a vector sorted by lane number, with the position of the last lane remembered and compared with
  the lane of the record before it is used.
- **Metrics:** ns per record, behavior of windows, idle order and revocation, and the code to keep.
- **Benchmark:** `dqstream_bench core`, release build, two runs of each option in turn; and a
  throwaway ignored test (3,000,000 records of `{"a":1}` with `null_ratio`, windows of 1,000, median
  of 11, four runs of each option in turn). Apple M2 Pro, macOS host, load average 5 to 8. Option (b)
  was not committed.
- **Result:** With 500 records of a lane in a row, (b) was 0.7 ns faster with 3 lanes, 2.0 ns with 12
  and 5.5 ns with 256, on a minimal record of 29 to 35 ns; with the lane changing on every record the
  difference was between -0.8 and +0.2 ns. In `core` the reference record got 5.5 ns (`null_ratio`)
  and 3.5 ns (all checks) faster, dense numeric records 51 and 58 ns (3%) slower in both runs,
  escaped strings with `null_ratio` 28 ns slower, and the other figures moved by less than 1%. The
  `core` differences are larger than a lane lookup can cost, so the layout of the compiled code is
  the likely cause, which was not checked. Windows, idle order and revocation behaved as before: the
  tests of the processor, the standard provider and the server passed, the allocation test included.
- **Chosen:** (a), because with 3 to 12 lanes the gain is 2 ns or less, under 1% of the cheapest
  `core` record, and (b) needs a map of our own of about 130 lines.

### Whole numbers in the SDK: `i128` vs `i64`

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `e94a951` (issue [#43](https://github.com/cetingokhan/dqstream/issues/43))
- **Goal:** choose the type of `Value::Integer` before the SDK is published, when it can still change.
- **Options:** (a) `i128`, which holds every signed and unsigned 64-bit number; (b) `i64`, with larger
  numbers as doubles. Both against the code before, where every number was a double.
- **Metrics:** ns per record, and which numbers stay exact.
- **Benchmark:** the first record shape of `core` in `dqstream_bench`, three rounds in alternating
  order; Apple M2 Pro, one thread, not otherwise idle.
- **Result:** with `null_ratio` alone, medians of 342 ns before, 346 ns with (a) and 347 ns with (b);
  with all checks 504, 513 and 506 ns, where single rounds differ by up to 17 ns. The new
  interface, of which this type is a part, costs about 1 to 3% per record; the width of the type makes
  no difference that this measurement can show. (b) rounds unsigned ids and hashes above 2^63.
- **Chosen:** (a): exact for every 64-bit number at no measurable cost over (b).

### What goes to crates.io: the SDK alone vs every crate

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `e94a951` (issue [#43](https://github.com/cetingokhan/dqstream/issues/43))
- **Goal:** let people outside the repository write providers and build a binary with them.
- **Options:** (a) publish `dqstream_sdk` only, and take the engine from the tag of a release;
  (b) publish the SDK, the engine and the providers.
- **Metrics:** what has to be kept stable, and what a custom build has to write.
- **Benchmark:** none; (a) was tried with a project outside the repository.
- **Result:** (b) makes the inside of the engine a public interface that every refactoring may
  break, and a version there can never be taken back. (a) keeps the promise to one small crate, but
  a custom binary needs a `[patch.crates-io]` entry, or it has two different SDKs and does not build.
- **Chosen:** (a): three lines in a manifest cost less than a promise about the whole engine.

### Reading Avro and Protobuf: a plan per schema vs the libraries' value trees

- **Date and version:** 2026-12-22, `0.1.0-rc.1` at commit `079d1a0`
- **Goal:** how to read a few fields of binary records within the memory rules, before planning the
  [message formats](design/message-formats.md).
- **Options:** (a) compile the schema and the configured paths into a plan and walk the bytes;
  (b) decode every record with `apache-avro` 0.23 and `prost-reflect` 0.16.
- **Metrics:** ns and allocations per record, and whether shortened records are refused.
- **Benchmark:** a throwaway microbenchmark, one record shape of about 700 bytes, 5 of 15 fields
  read, median of 7 runs of 100,000; Apple M2 Pro, one thread, not otherwise idle.
- **Result:** Avro took 407 ns with (a) and 2645 ns with (b), Protobuf 170 ns and 2928 ns; our JSON
  extractor took 981 ns for the same content. (a) allocated nothing, (b) 74 and 34 times per record.
  The prototype refused every shortened Avro record, but took 22 of 740 shortened Protobuf records
  for valid ones, which the format allows. (a) means decoders of our own to test and fuzz.
- **Chosen:** (a) for the proposal, with the libraries reading schemas and serving as the reference in
  tests. Each decoder is measured again when it is built.

### Sink `publish`: `failed` only vs a second `problems` value

- **Date and version:** 2026-12-21, `0.1.0-rc.1` at commit `b042eab` (issue [#165](https://github.com/cetingokhan/dqstream/issues/165))
- **Goal:** decide what a sink that asked for failures gets when a check could not decide
  (`status: error`).
- **Options:** (a) `failed` only, errors excluded; (b) `failed`, plus `problems`, which also takes
  errors.
- **Metrics:** how surprising each is for an operator, and whether a sink can silently drop a
  result that is not a pass.
- **Benchmark:** none; judged on behavior.
- **Result:** an error is not a pass, and with (a) a failures-only sink drops it without a trace.
  With both values, `failed` keeps its literal meaning and an operator who wants errors too writes
  `problems`, one word more.
- **Chosen:** (b): `failed` stays literal, `problems` covers failed and error.

### Sink `publish`: filter in the pipeline vs wrap the sink in the engine

- **Date and version:** 2026-12-21, `0.1.0-rc.1` at commit `b042eab` (issue [#165](https://github.com/cetingokhan/dqstream/issues/165))
- **Goal:** where to drop the results a sink did not ask for.
- **Options:** (a) in `pipeline.rs`, where results are stored and handed to sinks; (b) an `Output`
  wrapper built in `engine.rs` beside the sink.
- **Metrics:** how many places know about the setting, whether retries and commits change, and how
  providers stay unaware.
- **Benchmark:** none; judged on behavior and on the existing tests.
- **Result:** both keep providers unaware and commit the same position. (b) keeps `pipeline.rs` free
  of the setting: the wrapper hands the sink only what it asked for, and an empty batch is the
  sink's `Ok(())`, so storing and committing are exactly as before.
- **Chosen:** (b): one place changes and the pipeline stays as it is.

### Kafka fetch size: `fetch.max.bytes` left to the client (16 MiB) vs 8 MiB vs 4 MiB

- **Date and version:** 2026-12-20, `0.1.0` at commit `c81b214`
- **Goal:** the 16 MiB read-ahead is bounded, but a fetch response lands on top of it, up to 1 MiB
  per partition; see whether capping `fetch.max.bytes` lowers the memory of a source with many
  partitions that is behind, without costing speed.
- **Options:** (a) not set (current): `librdkafka` 2.16 lowers its default of 50 MiB to the
  read-ahead, so a response holds at most 16 MiB; (b) 8 MiB; (c) 4 MiB. Lower values were not
  measured, nor was a distant broker, where a smaller response also limits what one connection
  carries per round trip.
- **Metrics:** records per second, processor seconds per million records and peak memory while
  working off a backlog, and when each partition's windows were done.
- **Benchmark:** `./dqdev bench -- scenario catch-up --checks all --runs 3` on 3 partitions, two
  rounds. On 12 partitions (four rounds with 1.5 million records and four with 1.2 million) and on
  24 (two rounds, 2.4 million) the same scenario, with the partitions and records changed in
  `tools/bench` and `fetch.max.bytes` read from an environment variable in the Kafka source, both
  temporary and not committed. Every value ran once per round, in alternating order and back to
  back; one more pass, one run per value, noted when each partition's windows arrived. Apple M2 Pro,
  Docker with 12 CPUs, Kafka 3.9.0 on the same machine, with other work running (load average 5 to
  20).
- **Result:** On 3 partitions a response holds at most 3 MiB, so the three were the same: 783,000 to
  788,000 records/s in windows of 1,000, at 43 to 44 MiB. On 12 partitions, with 1.2 million records
  so that every window closes, peak memory fell from 68 MiB (default) to 53 (8 MiB) and 47 (4 MiB)
  in windows of 1,000, and from 65 to 55 and 45 in windows of 100,000, while the speed stayed the
  same: 756,000, 763,000 and 757,000 records/s, and 834,000, 848,000 and 843,000. But a response
  that cannot hold every partition makes them advance unevenly: the 12 were done within 20 ms of
  each other by default, and 0.4 s (8 MiB) or 0.6 s (4 MiB) apart in a run of 1.5 s with the smaller
  values. With 1.5 million records, where the last 25,000 of each partition lie outside the windows
  of 100,000, that showed as 13% and 10% fewer records per second. The default does the same above
  16 partitions (on 24, 15 were done after 2.2 s and 7 only after 3.0 s), and its 16 MiB holds: 24
  partitions with 16 MiB set peaked at 69 MiB, like the default, and with 50 MiB at 117 MiB.
- **Chosen:** (a), as it is: the 13 to 20 MiB saved on 12 partitions, none on 3, cost partitions
  that advance unevenly while behind, and a memory budget
  ([#41](https://github.com/cetingokhan/dqstream/issues/41)) is the better way to save it.

### Counting allocations in tests: `stats_alloc` vs `dhat` vs a counting allocator of our own vs review alone

- **Date and version:** 2026-12-20, `0.1.0` at commit `c81b214`
- **Goal:** make "no allocation per record" a test instead of a matter for review, for the
  processor and for every check, without a new dependency in a release build.
- **Options:** (a) `stats_alloc` 0.1.10; (b) `dhat` 0.3.3 in its heap usage testing mode; (c) a
  `GlobalAlloc` that counts, written here; (d) no test, review alone, as before.
- **Metrics:** whether it counts what a stretch of code allocates, `unsafe` in our crates,
  dependencies, license, how it shares a process with other tests, and whether it finds an
  allocation that is put into a check on purpose.
- **Benchmark:** none for the choice, which was judged on the documentation of the crates and
  tried on this code: an allocation added to `observe` of each of the four built-in checks, and
  16 kinds of record through the processor in a throwaway probe, of which the test keeps six.
  Apple M2 Pro, debug build.
- **Result:** `stats_alloc` (MIT, one file, no dependencies) counts what is allocated since a
  `Region` was made, and its `INSTRUMENTED_SYSTEM` installs without `unsafe` in our crates.
  `dhat` has eight direct dependencies, and a counting
  allocator written here needs `unsafe impl GlobalAlloc`, which `unsafe_code = "forbid"` refuses.
  An allocation added to `observe` of each built-in check was found, at 0.94 to 1.00 for each
  additional record. The processor test measured one allocation for each record that has an
  object or a list nested two levels deep that no rule reads, a string with an escape that a rule
  reads, or a key with an escape, and three for each record that is not JSON, all inside
  `serde_json`; flat records cost none, which qualifies "the record path does not allocate" of the
  [allocator entry](#global-allocator-system-vs-mimalloc-vs-jemalloc). The release tree is the same
  before and after (`cargo tree -e normal -p dqstream`).
- **Chosen:** (a), behind the `conformance` feature of the SDK: it is the smallest, needs no
  `unsafe`, and the test crate installs it and hands it to the kit, which does not re-export it
  (a macro of the SDK that installs it would have to).

### Window history of an alert counter: `Vec` and `remove(0)` vs `VecDeque` and `pop_front`

- **Date and version:** 2026-12-20, `0.1.0` at commit `c81b214`
- **Goal:** a counter whose positions cannot be committed remembers up to 16,384 windows, and
  once it was full each new window shifted all 512 KiB of them to forget the oldest.
- **Options:** (a) a `Vec`, forgetting with `remove(0)` (current); (b) a `VecDeque`, forgetting
  with `pop_front`.
- **Metrics:** ns per window counted with a full history, for one counter and for 60 counters
  (12 lanes with 5 checks); and with commits arriving, where a counter holds 2 windows.
- **Benchmark:** the ignored test `history_speed`, `cargo test --release -p dqstream_processor --
  --ignored history_speed --nocapture`: median of 7 runs, two rounds with (a) and (b) one after
  the other, Apple M2 Pro, on the host while other builds were running (load average 6 to 20).
- **Result:** with a full history one counter took 10,031 and 10,821 ns per window with (a) and
  21 and 21 ns with (b); 60 counters took 15,859 and 11,916 ns with (a) and 48 and 58 ns with
  (b). With commits arriving both took 26 to 27 ns.
- **Chosen:** (b): the cost no longer grows with the history, and the usual case is unchanged.

### Memory limit of the CI `smoke` gate: 26 MiB vs 40 MiB vs 64 MiB

- **Date and version:** 2026-12-20, `0.1.0` at commit `c81b214`, and `37cd478` for the stop of 9 s
  and the check of the chosen limit (issue #41)
- **Goal:** the CI run of `smoke` fails when `dqstream` reaches more memory than a limit, which has
  to be low enough to catch a leak or a large new buffer and high enough that a slow shared runner
  does not trip it.
- **Options:** 26 MiB (twice the highest normal peak), 40 MiB and 64 MiB.
- **Metrics:** peak resident set (`VmHWM`) of `dqstream` in `smoke` (10,000 records/s for 60 s, one
  pipeline, `null_ratio` on 5 fields): in normal runs, on 4 CPUs like a CI runner, and with the
  engine stopped for 6 s and for 9 s, as a starved runner would leave it.
- **Benchmark:** `./dqdev bench -- scenario smoke --report ...`: 4 runs on 12 CPUs, 2 under `taskset
  -c 0-3`, and 2 with `SIGSTOP` and then `SIGCONT` sent to the engine; Apple M2 Pro, Docker with 12
  CPUs, Kafka 3.9.0 on the same machine, other jobs running (load average 25 to 35).
- **Result:** normal runs peaked at 11.6 to 11.8 MiB on 12 CPUs and at 12.2 and 13.2 MiB on 4. A
  stop of 6 s raised the peak to 24.1 MiB and one of 9 s to 35.7 MiB; beyond 10 s of records
  waiting the run is given up and fails anyway. 26 MiB fails on a stop of 6 s, and 64 MiB lets a
  run use five times the normal peak.
- **Chosen:** 40 MiB: three times the normal peak, above the 35.7 MiB of a stop of 9 s, and it
  still fails a leak of more than about 50 bytes per record (28 MiB over the 600,000 records of a
  run).

### Result messages of the Kafka sink: a key and a body of their own per result vs buffers reused

- **Date and version:** 2026-12-20, `0.1.0` at commit `c81b214`
- **Goal:** the sink wrote every result into a new `Vec`, built its key with `format!` and kept
  all the messages of a publish until the last was sent, although the client copies the key and
  the body when it queues a message.
- **Options:** (a) as before: `serde_json::to_vec` and `format!` for every result, all collected,
  then sent in groups of at most 4 MiB; (b) one buffer for the key and one for the body, reused
  for every result, each message queued as soon as it is written, and the receipts of a group
  awaited when the next message would take it beyond 4 MiB.
- **Metrics:** microseconds per publish of 100 results of 1.2 KB with ten violation records each,
  until the messages are queued and until every receipt is in; calls to the allocator; the bytes
  of every key and body, which must not change.
- **Benchmark:** `cargo test --release -p dqstream_provider_kafka --lib -- --ignored
  publish_speed --nocapture`, a mock broker in the same process; two sessions in which the builds
  of (a) and (b) alternated eight times, each time the median of 7 runs of 200 publishes. The
  step that makes the messages alone was timed with a throwaway program that counts the calls to
  the allocator, which is not kept because the workspace forbids `unsafe`. Apple M2 Pro, host,
  other builds running (load average about 18 in the second session).
- **Result:** in the second session queued after 183 µs became 171 µs (-7%), and every receipt
  was in after 602 µs became 540 µs (-10%); the first, under heavier load, gave -10% and -16%,
  and (b) was faster in all 16 pairs of runs. The step that makes the messages alone went from
  163 µs to 117 µs per publish (-29%) and from 707 to 11 calls to the allocator; for one result
  it is unchanged. The bytes of keys and bodies are the same, pinned by a test.
- **Chosen:** (b), because it saves about seven calls to the allocator per result, holds one
  message instead of the whole batch, and the receipts arrive sooner too, probably because the
  first messages are on their way while the later ones are written.

### Bin of a `psi_drift` value: binary search vs linear scan vs counting vs arithmetic

- **Date and version:** 2026-12-21, `0.1.0` at commit `6d0c3dc` (#35, #37)
- **Goal:** choose how `psi_drift` finds the bin of each numeric value, its only cost per record.
- **Options:** (a) `partition_point` on the edges; (b) a linear scan that stops at the first edge
  above the value; (c) counting the edges at or below the value without a branch; (d) arithmetic
  for edges of equal width, corrected at the edges.
- **Metrics:** ns per value at 10, 20, 100 and 1,000 bins; whether it works for any baseline.
- **Benchmark:** a throwaway microbenchmark of 20 million uniform random values (the worst case for
  branch prediction), best of five, release build with `lto`; then `dqstream_bench core` with
  `psi_drift` on three numeric fields of ten bins. Apple M2 Pro, macOS, host, one thread.
- **Result:** (a) 2.4, 3.2, 4.8 and 7.6 ns; (b) 9.8, 12.0, 27.1 and 175 ns; (c) 1.9, 2.9, 8.8 and
  83 ns; (d) 4.5, 3.4, 2.3 and 2.1 ns, but only for equal widths, which a baseline made from
  quantiles does not have. With (a), `psi_drift` adds 18 ns per record to `null_ratio` alone
  (344 to 361 ns), against 10 ns for `numeric_statistics`.
- **Chosen:** (a): within half a nanosecond of the best at the usual 10 to 20 bins, never far
  behind at any size, and correct for any edges without a second path to test.

### Malformed records: configured fields unreadable vs the whole record invalid

- **Date and version:** 2026-12-20, `0.1.0` at commit `37cd478` (issue [#84](https://github.com/cetingokhan/dqstream/issues/84))
- **Goal:** define which records count as malformed.
- **Options:** (a) a record whose configured fields cannot be read; (b) a record that is not valid
  JSON and UTF-8 as a whole.
- **Metrics:** what a user learns from the count, and the work for each record.
- **Benchmark:** none; judged on behavior.
- **Result:** a record that is cut short or invalid as JSON counts as malformed with both, whatever is
  configured. They differ for text in fields that no target reads: (a) does not check it for UTF-8,
  which (b) would have to do for every record.
- **Chosen:** (a), because it keeps the fast path and still finds the records that are cut short or not JSON.

### Commits: after every round vs at most every 500 ms

- **Date and version:** 2026-12-20, `0.1.0` at commit `9d7d6f6`
- **Goal:** every round committed its positions with a blocking request and saved the state with
  two file syncs, which costs a broker round trip per round when the broker is far away.
- **Options:** (a) commit after every round that completed windows; (b) keep the positions of
  published windows and commit them, after saving the state, once 500 ms have passed since the last
  commit, and at the end. Other intervals were not measured.
- **Metrics:** records per second while working off a backlog, correctness of what is committed
  when a lane is taken away.
- **Benchmark:** `./dqdev bench -- scenario catch-up --checks all --runs 3`, Apple M2 Pro, Docker
  with 12 CPUs, Kafka 3.9.0 on the same machine (a local broker: the gain on a distant one is
  larger).
- **Result:** windows of 1,000: 804,170 to 843,857 records/s (+4.9%); windows of 100,000: 875,050
  to 892,661 (+2.0%). A restart or rebalance reads again what was published since the last commit,
  about 500 ms of the stream; on a quiet source that commit can be up to 5 s old. Results are stored
  before every commit and carry deterministic IDs. Positions of a lane taken away are dropped.
- **Chosen:** (b), because results are always stored before their positions are committed and the
  cost of waiting is only a little more to read again.

### File source: 8 KiB reads and a byte by byte search vs 256 KiB reads and `memchr`

- **Date and version:** 2026-12-20, `0.1.0` at commit `9d7d6f6`
- **Goal:** the file source cost more per line than all the checks together.
- **Options:** (a) `BufReader` of 8 KiB (each read of a `tokio` file is a trip to a thread pool) and
  `iter().position` for the line end, with every line copied to a buffer; (b) 256 KiB reads,
  `memchr`, and a line that lies in the block handed over from it without a copy. The review
  also measured 64 KiB (205 ns) and 1 MiB (129 ns) with `memchr`.
- **Metrics:** ns per line of a file of 200,000 lines of 1 KiB in the page cache, median of 7.
- **Benchmark:** the ignored test `file_read_speed`, `cargo test --release -p
  dqstream_provider_standard -- --ignored file_read_speed --nocapture`, Apple M2 Pro, macOS, host.
- **Result:** 1,116 ns per line (runs 1,055 to 1,458) became 147 ns (142 to 225). The source costs
  248 KiB more memory.
- **Chosen:** (b), 7.6 times faster at 248 KiB more memory; 256 KiB is where the gain flattens.


### Result producer: `linger.ms` 5 (librdkafka default) vs 0

- **Date and version:** 2026-12-20, `0.1.0` at commit `9d7d6f6`
- **Goal:** the engine waits for every receipt of a publish, so a producer that lingers to batch
  only adds latency to every round.
- **Options:** (a) the default `linger.ms=5`; (b) `linger.ms=0`. `1` was not measured.
- **Metrics:** latency p50 and p99 at the reference load, cores, peak memory.
- **Benchmark:** `./dqdev bench -- scenario reference --checks all --runs 3`, Apple M2 Pro,
  Docker with 12 CPUs, Kafka 3.9.0 on the same machine, nothing else running.
- **Result:** p50 14, 13, 14 ms became 4, 4, 4 ms; p99 19, 18, 19 ms became 8, 7, 8 ms; cores
  0.22 to 0.24 in both; peak memory 16 to 19 MiB before and 15 to 18 MiB after.
- **Chosen:** (b), because a publish already waits for all its receipts and nothing is gained by
  waiting for more records.

### Hash of `duplicate_ratio` values: SipHash vs foldhash

- **Date and version:** 2026-12-20, `0.1.0` at commit `9d7d6f6`, with the record shapes later
  added to `core`
- **Goal:** see whether a faster seeded hash should replace the keyed hash of each value, which is
  most of what `duplicate_ratio` costs.
- **Options:** (a) SipHash-1-3 through `std`'s `RandomState` (current); (b) `foldhash` 0.2
  `quality`; (c) `foldhash` 0.2 `fast`; (d) SipHash for text, `foldhash` for numbers and booleans.
- **Metrics:** ns per record of the check and of all checks; ns per hash; resistance to values made
  to collide.
- **Benchmark:** `dqstream_bench core` with the hash chosen at build time, three alternating rounds,
  and a throwaway microbenchmark of the hash alone; Apple M2 Pro, macOS, host, one thread.
- **Result:** with the check on five fields it added 91 ns per record with SipHash, 38 with either
  `foldhash` and 55 with the mix; all checks went from 497 to 440 and 438 ns. One hash took 12.5 ns
  against 2.9 ns for 36 B of text, and 53 against 7 ns for 200 B. On one ID field of 36 B that is
  about 10 ns per record, about 0.001 of a core at 100,000 records/s. `foldhash` claims only minimal
  resistance to chosen collisions.
- **Chosen:** keep SipHash: DQStream reads data it does not control, values made to collide could
  raise false duplicates and slow the lookups, and the gain is small for the usual setup.

### Kafka fetch: answer as soon as there is data vs wait for 64 KiB or 5 ms

- **Date and version:** 2026-12-20, `0.1.0` at commit `9d7d6f6` with `linger.ms=0` on the results
- **Goal:** see whether fewer, larger fetches lower the CPU of a steady load.
- **Options:** (a) the client defaults (current); (b) `fetch.min.bytes=65536` with
  `fetch.wait.max.ms=5`. Other values were not tried.
- **Metrics:** cores, latency and peak memory at 100,000 records/s.
- **Benchmark:** `./dqdev bench -- scenario reference --checks all --runs 3`, Apple M2 Pro, Docker
  with 12 CPUs, Kafka 3.9.0 on the same machine.
- **Result:** latency was 4 ms at p50 and 8 ms at p99 with both, cores 0.23 to 0.24 against 0.22 to
  0.24, and peak memory 16 to 21 MiB against 17 to 23. A low rate, where waiting could show in the
  latency, was not measured.
- **Chosen:** keep the defaults: no gain.

### Kafka source: a new stream for every record vs one stream per poll

- **Date and version:** 2026-12-20, `0.1.0`, a trial on top of commit `9d7d6f6` or a branch of it
  (the report does not record which)
- **Goal:** `recv()` builds and drops a message stream for every record.
- **Options:** (a) `consumer.recv()` per record (current); (b) one `consumer.stream()` per poll,
  drained with `now_or_never`, which needs `futures-util`.
- **Metrics:** records per second and peak memory while working off a backlog.
- **Benchmark:** `./dqdev bench -- scenario catch-up --checks all --runs 3`, Apple M2 Pro, Docker
  with 12 CPUs, Kafka 3.9.0 on the same machine.
- **Result:** windows of 1,000 went from 828,835 to 837,017 records/s (+1.0%) and windows of
  100,000 from 869,754 to 878,045 (+1.0%), within the noise of about 1%. Peak memory was 42 and
  40 MiB against 43 and 42.
- **Chosen:** keep `recv()`: no gain worth a new dependency.


### Queued read errors after a broker outage: skip them in the Kafka source vs wait less in the engine

- **Date and version:** 2026-12-19, `0.1.0` at commit `a7b59d3`
- **Goal:** a consumer that was not polled while the broker was away queues about 450 errors in
  30 s; the engine takes one per loop and waits up to 30 s after each, so 27 of 180 windows
  arrived and nothing for 10 minutes after the broker was back.
- **Options:** (a) the Kafka source skips the errors queued behind the first and still hands over
  records; (b) the engine stops waiting after a source error that is not the first, or lowers the
  maximum wait.
- **Metrics:** windows lost, time to the first result after the broker is back, log volume while
  it is away, size and reach of the change.
- **Benchmark:** a mock cluster test (450 errors queued, `errors_queued_while_nobody_polled_count_as_one`)
  and a real broker in Docker with three pipelines, 15 s and 50 s stops, two runs each.
- **Result:** (a) 180 of 180 windows, first read 2 to 4 s after a 15 s stop and 47 s after a 50 s
  stop (one 30 s wait on top of reconnecting and rejoining); the test fails on `a7b59d3` with
  about 450 errors reported and passes with the change. (b) was not built: any engine rule that
  works needs to know a queued error from a new one, which only the source can tell, and a lower
  maximum would also flood the log while the broker is away.
- **Chosen:** (a), in the source: the cause is in the queue of the Kafka client, so the fix
  stays in the provider and the backoff of the engine stays as it is.

### Kafka read-ahead: 16 MiB vs 8 MiB vs 4 MiB

- **Date and version:** 2026-12-18, `0.1.0` at commit `6033f0a`
- **Goal:** see whether a smaller `queued.max.messages.kbytes` lowers memory without losing speed.
- **Options:** 16,384 KiB (current), 8,192 KiB and 4,096 KiB.
- **Metrics:** records per second and peak memory while catching up; peak memory and cores at
  100,000 records/s.
- **Benchmark:** `./dqdev bench -- scenario catch-up --checks all --runs 3` and `scenario reference`,
  dev container on Apple M2 Pro.
- **Result:** catching up with windows of 1,000 and 100,000: 16 MiB read 531,963 and 866,880
  records/s at 46 and 40 MiB; 8 MiB 522,261 and 673,920 at 34 and 30 MiB; 4 MiB 402,654 and
  426,630 at 25 and 23 MiB. At a steady 100,000 records/s all three used 18–21 MiB.
- **Chosen:** keep 16 MiB: less read-ahead only saves memory while behind, and costs catch-up speed.

### Tokio runtime: one worker per CPU vs two vs the current thread

- **Date and version:** 2026-12-18, `0.1.0` at commit `6033f0a`
- **Goal:** see whether fewer runtime threads lower memory or CPU.
- **Options:** `Runtime::new()` (current), a multi-thread runtime with 2 workers, a current-thread
  runtime.
- **Metrics:** peak memory and cores at 100,000 records/s, one pipeline.
- **Benchmark:** `scenario reference --checks all --runs 3`, dev container on Apple M2 Pro.
- **Result:** memory was the same for all (20–24 MiB). The current-thread runtime used 0.21 cores
  against 0.22–0.24 for the others. One thread would run all pipelines of a process in turn.
- **Chosen:** keep `Runtime::new()`: the small saving is not worth limiting several pipelines.

### Release binary: with symbols vs `strip = "symbols"`

- **Date and version:** 2026-12-18, `0.1.0` at commit `6033f0a`
- **Goal:** see whether stripping the binary lowers memory at run time.
- **Options:** the current release profile vs the same with `strip = "symbols"`.
- **Metrics:** binary size; peak memory and cores at 100,000 records/s.
- **Benchmark:** `scenario reference --checks all --runs 3`, two rounds each, dev container on
  Apple M2 Pro.
- **Result:** the binary shrank from 14.2 to 11.8 MB. Peak memory did not drop (21–32 MiB stripped,
  20–21 MiB not) and cores stayed at 0.22–0.24, since symbols are not loaded at run time.
- **Chosen:** keep the symbols: no gain at run time, and panics and profiles keep function names.

### Memory of `duplicate_ratio` after a large window: keep it vs give it back

- **Date and version:** 2026-12-18, `0.1.0` at commit `6033f0a`
- **Goal:** stop one high-cardinality window from holding its memory for good, per check and lane.
- **Options:** always keep the capacity of the set vs shrink it to twice the last window when that
  window used less than a quarter of it, where a window under 1,024 values counts as 1,024.
- **Metrics:** capacity of the set after each window; ns per record.
- **Benchmark:** a unit test that counts capacity, and `./dqdev bench -- core`, Apple M2 Pro, one thread.
- **Result:** after a window of 200,000 values the set held 229,376 slots; a following window of
  10 values now brings it to 28, and windows of 5,000 values keep 7,168 without reallocating.
  Time per record did not change beyond noise (652 vs 670 ns for all checks, within run spread).
- **Chosen:** give it back with that margin: bounded memory at no measurable cost.

### Key lookup in extraction: linear scan vs bisecting sorted keys

- **Date and version:** 2026-12-18, `0.1.0` at commit `6271c84`
- **Goal:** keep the cost of looking up a record's keys low when one object has many configured
  fields.
- **Options:** scan the configured keys of a node for every key of the record vs sort them once
  and bisect when a node has more than 8.
- **Metrics:** ns per record at 5 and 40 fields.
- **Benchmark:** `./dqdev bench -- core` with `FIELDS` 5 and, temporarily, 40; Apple M2 Pro, one thread.
- **Result:** at 40 fields `null_ratio` went from 3,263 to 2,811 ns per record and all checks from
  5,963 to 5,650. At 5 fields both stayed the same (345 vs 342 ns), since the scan is kept there.
- **Chosen:** bisect above 8 keys, scan below.

### Global allocator: system vs mimalloc vs jemalloc

- **Date and version:** 2026-12-18, `0.1.0` at commit `3cc96ad`
- **Goal:** find out whether another allocator lowers memory or CPU of the binary.
- **Options:** the system allocator (glibc), `mimalloc` 0.1, `tikv-jemallocator` 0.6.
- **Metrics:** ns per record; peak memory and cores at a steady load.
- **Benchmark:** `./dqdev bench -- core` and `./dqdev bench -- scenario reference --checks all
  --runs 3` (100,000 records/s), dev container on Apple M2 Pro.
- **Result:** no allocator changed time per record beyond noise (652, 676 and 649 ns for all
  checks), as the record path does not allocate. Peak memory was 20–21 MiB with the system
  allocator, 36–39 MiB with mimalloc and 69–90 MiB with jemalloc; cores were 0.22–0.23 for all.
- **Chosen:** the system allocator: the others cost memory, gave no speed and add C code.

### Hashing in `duplicate_ratio`: hash the keyed hash again vs use it as is

- **Date and version:** 2026-12-18, `0.1.0` at commit `3cc96ad`
- **Goal:** cut the cost of `duplicate_ratio`, the slowest of the standard checks per record.
- **Options:** a `HashSet<u64>` with the default hasher, which hashes the already keyed hash a
  second time, vs a set whose hasher uses the `u64` as it is.
- **Metrics:** ns per record of the check alone and of all checks together.
- **Benchmark:** `./dqdev bench -- core` (`tools/bench/src/core_speed.rs`), Apple M2 Pro, one thread.
- **Result:** the check went from 289 to 180 ns per record, all checks from 734 to 652. Collision
  resistance is unchanged, since the value is still hashed once with a random key.
- **Chosen:** use the keyed hash as is: the second hash added cost and no protection.

### Extension model: compiled-in providers vs a plugin boundary

- **Date and version:** 2026-12-17, `0.1.0`, see [provider design](design/providers.md#measurements)
- **Goal:** decide how sources and checks are added without losing speed or memory safety.
- **Options:** reading the field in place, copying it, building the whole document tree, and a
  serialized plugin boundary as shared libraries use.
- **Metrics:** ns per record and allocations per record, at 200 B, 1 KiB and 16 KiB.
- **Benchmark:** a throwaway microbenchmark, Apple M2 Pro, one thread, records already in memory.
- **Result:** in place cost 235 ns and no allocation per 1 KiB record; the plugin boundary 399 ns
  and 2 allocations, and the gap grows with the record. Building the document tree cost 865 ns and
  17 allocations.
- **Chosen:** compiled-in providers that read only the configured fields in place; see the
  [extension model](standards.md#extension-model).
