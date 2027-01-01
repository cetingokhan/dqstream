# DQStream Project Plan

## 1. Vision

DQStream is an open source, memory-efficient data quality and drift monitor that attaches to an existing data stream without any change to producers or consumers.

It is not tied to one broker. The core knows windows, positions and checks, and no external system; every stream system is a provider that is compiled in. Apache Kafka is the first provider, Apache Iggy is planned, and any stream that can be read again from a known position can follow, one provider crate each.

It is written in Rust. Its memory use is bounded, and we **measure and publish** it.

Long-term aim: a community with contributors from several organizations.

## 2. Users and Problem

Data and platform engineers whose messages are individually valid but drift over time (null ratio rises, distribution shifts, volume drops), and who do not want to operate a stream processing cluster to notice it.

## 3. Principles

1. **Trustworthy results.** The same input gives the same result, including after a restart.
2. **Bounded memory.** Memory does not grow with window size or throughput.
3. **First result in 10 minutes.** One binary or container, clear errors, generated configuration.
4. **Easy to contribute to.** Adding a check touches one crate and needs no knowledge of any broker.
5. **Exemplary Rust.** The code should be worth reading: no `unsafe`, no `unwrap` outside tests,
   `clippy::pedantic` with warnings as errors, typed errors, borrowing instead of copying,
   backpressure through bounded queues, and claims about speed backed by benchmarks.

## 4. Scope

### In v0.1
- A provider SDK, so sources, checks, outputs and notifiers can be added without changing the core; telemetry joins when the engine uses it ([design](design/providers.md)); providers are compiled in, never loaded at run time ([rule](standards.md#extension-model))
- Stream broker providers for source and results, with Kafka as the first; JSON messages
- Standard provider: built-in checks, file source, file output and HTTP output and notifier
- Encrypted and authenticated broker connections; for Kafka TLS and SASL (PLAIN, SCRAM)
- A single DQStream instance per deployment
- `json_root` field extraction
- Checks: `null_ratio`, type/schema, range and set, volume and freshness, duplicates, unreadable records, text pattern and length, conditions across fields, deviation from a reference average, PSI drift
- `profile` command: samples a stream, proposes YAML and writes a baseline
- YAML configuration, multiple isolated pipelines
- Several workers for one pipeline, to use several processor cores ([#201](https://github.com/cetingokhan/dqstream/issues/201))

### Not in v0.1
Anything that is not listed above waits until after v0.1, among it:

- `regex` extraction (first candidate after v0.1)
- Avro, Protobuf, Schema Registry
- Apache Iggy, Redis Streams, Arrow Flight, Pub/Sub
- Running several replicas or a multi-node cluster
- Sliding windows, and joins between streams
- SASL GSSAPI and OAUTHBEARER for Kafka
- Blocking or rerouting messages: DQStream observes and reports
- Alerts in the format of particular services, such as Slack
- Metrics for Prometheus ([#50](https://github.com/cetingokhan/dqstream/issues/50)), unless they are ready in time: v0.1 does not wait for them
- Web UI, ML-based anomaly detection, data transformation

## 5. Behavior Contract

- **Windows are per lane**, the ordered part of a stream: in Kafka, a partition. A window closes on a record count, or earlier on a duration measured with record timestamps if one is set. The count is required, so that a wrong timestamp cannot keep a window open. An idle timeout closes it when no data arrives; only this case may differ on replay.
- **No raw buffering.** Each check updates an accumulator whose size has a limit set in advance, never one that holds records. The one exception has to be asked for in the pipeline file: the positions, and with `include_values` the values, of at most `violations.max_records` records that broke a rule are held until their result is published.
- **Commit after publish.** A position is committed only after the results covering it are published. Delivery is at-least-once; each result has a deterministic ID (pipeline, stream, lane, position range, field, check) so consumers can deduplicate.
- **Unfinished windows are not persisted.** After a restart, or when a lane moves to another instance, they are rebuilt from the last committed position. Once an instance knows that a lane was taken away, it publishes and commits nothing more of it.
- **Baselines are explicit.** A baseline is a versioned file with fixed histogram bins (numeric) or, [once that is built](https://github.com/cetingokhan/dqstream/issues/38), top-K categories. It is created by `profile` or by hand, and is replaced only on request. Without a baseline, a PSI check is a configuration error.
- **Low-noise alerts.** A check can require N consecutive failing windows before it alerts.
- **Data flow is never interrupted.** DQStream is not between producers and consumers. A failed check
  produces a result and processing continues.
- **Failures are contained.** A failing pipeline does not stop the others. Its own errors are handled as follows:

| Situation | Behavior |
|---|---|
| A check fails | Publish the result, continue |
| Malformed message | Count and report it, continue |
| Transient source or output error, such as a broker that is down | Retry with backoff |
| Results cannot be published | Pause consumption, keep retrying, commit nothing |
| Permanent error (authentication, authorization, a topic or stream that is gone) | Stop that pipeline, log it, and start it again after a growing wait |
| No pipeline left running | Exit with a non-zero code, so the supervisor can restart or alert |
| Invalid configuration | Refuse to start |

- **No payloads in logs** at `info` level or above.
- **One replica.** v0.1 runs as a single instance, so local state is never split between processes.
- **Secrets stay out of logs** and can be supplied through environment variables.

## 6. Architecture Decisions

| Topic | Decision | Reason |
|---|---|---|
| Providers | Every external system is a provider crate, compiled in; outputs and notifiers may also be separate containers | Extensible without changing the core, no `unsafe`, no run-time cost |
| Core library | Windows, accumulators and checks have no broker or async dependency; brokers are adapters | Testable without a broker, reusable with any of them |
| Check API | `observe`, which judges each record, then `finish()` for the window | No check needs the whole window in memory |
| Source API | Lend the payload without copying | No copy per message |
| Apache Arrow | Not in the core path | Incremental accumulators do not need it |
| Rules | Built-in checks in Rust, one of which takes its rule as an expression (`rule`) | Who does not use expressions pays nothing for them |
| Reference windows | The engine keeps the aggregates; after a restart they are built again by reading the data again | No state file or database for them |
| State | `StateStore` trait, atomic file snapshot by default | Faster builds, easier contribution; another store can follow behind the trait |
| librdkafka | Set prefetch limits explicitly | Its defaults would dominate the memory footprint |

## 7. Memory and Performance Targets

Reference load: 1 pipeline, 3 partitions, 5 fields, 1 KB messages, 100,000 messages per second.
Measured on 2026-12-27, see [benchmarks](benchmarks.md).

| Target | State |
|---|---|
| Peak resident memory under 100 MB | Confirmed: 15 MiB on Linux at the reference load, 43 MiB while catching up |
| Resident memory flat when window size grows 100 times | Confirmed: 16 MiB with windows of 1,000 records, 15 MiB with 1,000,000 |
| Results published with the hardware used | Done |
| A configurable memory budget | Done: an [estimate from the settings](running.md#memory-budget), not an enforced limit |
| A memory regression check in CI | Done: the [smoke run](development.md#the-smoke-benchmark-in-ci) and the [memory test](development.md#memory-held) |

## 8. Milestones

### M0 to M2 - Foundation, first slice, trust
Done. What works is in the [README](../README.md#what-works-today), what changed in the
[changelog](../CHANGELOG.md).

### M3 - Checks and drift
- [x] Duplicate check (`duplicate_ratio`)
- [x] Groundwork for rules: records that break a rule are reported
- [x] Type of a field, and missing or unexpected fields of a record ([#30](https://github.com/cetingokhan/dqstream/issues/30), [#221](https://github.com/cetingokhan/dqstream/issues/221))
- [ ] Range, set, volume and freshness checks ([#31](https://github.com/cetingokhan/dqstream/issues/31), [#32](https://github.com/cetingokhan/dqstream/issues/32), [#33](https://github.com/cetingokhan/dqstream/issues/33), [#34](https://github.com/cetingokhan/dqstream/issues/34))
- [x] Rules across the fields of a record, with a built-in check for conditions and comparisons ([#81](https://github.com/cetingokhan/dqstream/issues/81), [#82](https://github.com/cetingokhan/dqstream/issues/82))
- [x] Unreadable record check ([#84](https://github.com/cetingokhan/dqstream/issues/84))
- [x] Text pattern and length check ([#85](https://github.com/cetingokhan/dqstream/issues/85))
- [x] Numeric statistics of a window ([#86](https://github.com/cetingokhan/dqstream/issues/86))
- [ ] Groundwork for rules: the engine keeps aggregates over a reference window ([#93](https://github.com/cetingokhan/dqstream/issues/93))
- [ ] Check for deviation from the average of the reference window ([#91](https://github.com/cetingokhan/dqstream/issues/91))
- [x] Baseline format and PSI for numeric fields ([#35](https://github.com/cetingokhan/dqstream/issues/35), [#37](https://github.com/cetingokhan/dqstream/issues/37))
- [ ] PSI for categorical fields ([#38](https://github.com/cetingokhan/dqstream/issues/38))
- [x] `profile` command ([#36](https://github.com/cetingokhan/dqstream/issues/36))

### M4 - v0.1.0 release
- [x] Published benchmarks
- [x] Documented release process
- [x] Release process: check the name ([#42](https://github.com/cetingokhan/dqstream/issues/42))
- [x] Publish the SDK and document custom builds ([#43](https://github.com/cetingokhan/dqstream/issues/43))
- [ ] Builder image: a list of providers in, an image with them out ([#44](https://github.com/cetingokhan/dqstream/issues/44))
- [x] Base images pinned by digest, and updated by Dependabot pull requests ([#108](https://github.com/cetingokhan/dqstream/issues/108))
- [x] Published container image and binaries ([#39](https://github.com/cetingokhan/dqstream/issues/39))
- [ ] 10-minute quickstart ([#40](https://github.com/cetingokhan/dqstream/issues/40))
- [ ] Documentation site and end-to-end documentation management ([#60](https://github.com/cetingokhan/dqstream/issues/60))
- [ ] Benchmarks: direct mode, replay of finite streams and injected errors ([#73](https://github.com/cetingokhan/dqstream/issues/73), [#74](https://github.com/cetingokhan/dqstream/issues/74))

### After v0.1
[Message formats](design/message-formats.md) other than JSON: the `format` setting ([#169](https://github.com/cetingokhan/dqstream/issues/169)), then plain and delimited text ([#170](https://github.com/cetingokhan/dqstream/issues/170), [#171](https://github.com/cetingokhan/dqstream/issues/171)), Avro ([#172](https://github.com/cetingokhan/dqstream/issues/172)), the schema registry ([#173](https://github.com/cetingokhan/dqstream/issues/173)) and Protobuf ([#174](https://github.com/cetingokhan/dqstream/issues/174)). MessagePack, CBOR and AWS Glue when someone needs them ([#175](https://github.com/cetingokhan/dqstream/issues/175), [#176](https://github.com/cetingokhan/dqstream/issues/176))

Providers for Redis Streams ([#219](https://github.com/cetingokhan/dqstream/issues/219)) and Apache Iggy ([#45](https://github.com/cetingokhan/dqstream/issues/45), [#46](https://github.com/cetingokhan/dqstream/issues/46), [#47](https://github.com/cetingokhan/dqstream/issues/47), [#48](https://github.com/cetingokhan/dqstream/issues/48)), a notifier that tries again ([#49](https://github.com/cetingokhan/dqstream/issues/49)), metrics for Prometheus ([#50](https://github.com/cetingokhan/dqstream/issues/50)), more sources, several replicas, checks for distinct values, sequence order and percentiles ([#87](https://github.com/cetingokhan/dqstream/issues/87), [#88](https://github.com/cetingokhan/dqstream/issues/88), [#89](https://github.com/cetingokhan/dqstream/issues/89)), and values of the reference window in expressions ([#95](https://github.com/cetingokhan/dqstream/issues/95)). High-volume deployments ([#90](https://github.com/cetingokhan/dqstream/issues/90)) are on this list too.

Also kept for later quality rules: **sliding windows** ([#76](https://github.com/cetingokhan/dqstream/issues/76)), **joins between streams** ([#77](https://github.com/cetingokhan/dqstream/issues/77)) and running as a
**multi-node cluster** ([#78](https://github.com/cetingokhan/dqstream/issues/78)). Each needs its own design first: a join has to hold keys or records, which
"no raw buffering" in the [behavior contract](#5-behavior-contract) does not allow today. How they
will be measured is in the [benchmarking design](design/benchmarking.md#later-joins-sliding-windows-and-clusters).

## 9. Community

1. **Open the project up:** a public roadmap, `good first issue` labels, a guide for writing a check, design decisions discussed in issues.
2. **Earn users and contributors:** regular releases, timely review, new committers invited on merit.

## 10. Success Criteria for v0.1

- A new user gets a first result from their own stream within 10 minutes.
- Restarting the process neither loses nor changes a window result.
- Memory targets are met and reproducible by others.
- A new check can be added without touching ingestion or output code.
