# Design: providers

The extension model, providers compiled in, is [enforced](../standards.md#extension-model). The
interfaces are in [`sdk/`](../../sdk/src/lib.rs), and how to implement them is in
[writing a check or a provider](../writing-a-check.md). This page explains why they are as they are.

**Telemetry is planned and is not part of the SDK yet.** The engine does not create or call it,
so providers cannot register it until it does.

## Goal

Add a broker, a check, a destination, an alert channel or a metrics system **without changing
DQStream itself**, in the spirit of Apache Airflow's providers. Kafka is a provider like any other.

## Core and providers

The core knows windows, offsets, checks, alert rules and error handling. It knows no external
system. A provider is a Rust crate that depends on the SDK and registers what it offers.

| Extension point | Does | Examples |
|---|---|---|
| Source | Reads records, commits positions | Kafka, Apache Iggy, Redis Streams |
| Check | Accumulates values, gives a verdict per window | `null_ratio`, PSI, a company rule |
| Output | Receives every result | Kafka topic, S3, a database |
| Notifier | Receives alerts only | webhook, Slack, PagerDuty |
| Telemetry (planned, not in the SDK yet) | Receives engine events and measurements | Prometheus, OpenTelemetry |

Decoders (Avro, Protobuf) and extractors (`regex`) can become extension points later.

## How a provider is added

Rust has no stable binary interface, so this is the main decision.

| Option | Without rebuilding | Cost |
|---|---|---|
| **A. Compiled in (accepted)** | No | None at run time; no `unsafe` |
| B. Shared libraries loaded at start | Yes | `unsafe`, strict version matching, a crash takes the process down; copies unless raw pointers cross |
| C. Separate process (gRPC, Arrow Flight) | Yes, any language | Copies, serialization, more to operate |
| D. WebAssembly | Yes, sandboxed | Heavy runtime; poorly suited to brokers |

**Decision: A for sources and checks**, which sit on the path of every record. Outputs and
notifiers carry little data, so they may also be separate containers fed over the network.
It keeps the memory and safety goals. "Without changing DQStream" then means:
write your own crate and build a binary with a few lines, instead of installing a package into a
running system. D can be reconsidered later for checks only.

```rust
fn main() -> std::process::ExitCode {
    dqstream::Engine::builder()
        .provider(dqstream_provider_kafka::provider())
        .provider(acme_checks::provider()) // your own crate, in your own repository
        .run()
}
```

The official binary and image contain the official providers, selected with Cargo features.

A provider set can be turned into an image without a local Rust installation: a builder image
reads a list of provider crates and compiles them into one binary (not built yet).

## What others do

- **Apache Iggy** keeps records in reference-counted `bytes::Bytes` and reads them through borrowed
  views. Its connector plugins are shared libraries, and batches cross that boundary serialized:
  the payload is encoded by the runtime and decoded into an owned `Vec<u8>` by the plugin
  ([sdk/src/sink.rs](https://github.com/apache/iggy-connectors/blob/master/sdk/src/sink.rs)).
- **Apache DataFusion** extends through compile-time traits, aggregates with incremental
  [accumulators](https://docs.rs/datafusion/latest/datafusion/physical_plan/trait.Accumulator.html)
  that report their size, and accounts only for large memory users through a
  [memory pool](https://docs.rs/datafusion/latest/datafusion/execution/memory_pool/trait.MemoryPool.html).
  Its optional runtime boundary,
  [datafusion-ffi](https://github.com/apache/datafusion/blob/main/datafusion/ffi/README.md),
  requires the same major version on both sides and cannot check the layout at run time.

## Measurements

A throwaway microbenchmark, 2026-12-17: Apple M2 Pro, one thread, system allocator, records
already in memory (no broker or network). Each path finds the nulls of one JSON field.

| Path, ns per record (allocations) | 200 B | 1 KiB | 16 KiB |
|---|---|---|---|
| In place, only the field | 165 (0) | 235 (0) | 1619 (0) |
| Copy, only the field | 182 (1) | 279 (1) | 1930 (1) |
| In place, whole document tree | 739 (17) | 865 (17) | 2895 (17) |
| Serialized plugin boundary, only the field | 222 (2) | 399 (2) | 3394 (2) |

Holding a window of 1000 records costs 224 KB, 1 MB and 16 MB of heap for these sizes; counting as
records arrive costs none. The serialized path imitates a plugin boundary; it is not Iggy's code.
With `mimalloc` only the allocating paths got faster.

## Memory rules

In order of effect:

1. **Checks are incremental.** Never keep a window of records.
2. **Read only the configured fields.** Never build a document tree on the record path.
3. **Lend payloads.** No copy between the broker library and the check.
4. State that grows with distinct values has a limit and reports its size.
5. Release builds use LTO and one codegen unit. A custom allocator waits for a benchmark that
   needs it.

Columnar (Arrow) batches stay out of the core path: these checks read one value at a time, so
there is nothing to gain yet. This is a judgment, not a measurement.

## Interfaces

Performance rules built into the interfaces:

- A source **lends** payloads, so nothing is copied, and allocates one future per batch.
- Checks are synchronous and keep a bounded accumulator; no allocation per value is required.
- A position is a `lane` (partition) and an ordered number. Sources that cannot replay from a
  position cannot promise at-least-once delivery and are out of scope until designed for.

## Configuration

Each `kind` is looked up in the registry, and each provider validates its own settings.
Connections are declared once and reused, and secrets come from the environment: see
[named connections](../running.md#named-connections).

## Failure semantics

| Part | When it fails |
|---|---|
| Source | Transient: retry. Permanent: stop the pipeline |
| Required output | Pause consumption, retry, commit nothing |
| Optional output | Bounded queue, tried once per batch; what does not fit or fails is dropped and logged; never blocks commit. When the pipeline stops it gets a few seconds to finish |
| Notifier | The same, and it is given only the results of checks that alert |
| Telemetry (planned) | Bounded queue; drop and log; never blocks the pipeline |
| Check | Report the error as that check's result; continue |

`providers/standard` needs no external system. It serves tests, and as a second implementation of
the source and output interfaces it shows early whether they are really broker independent.

## Rules

- The core never depends on a provider; a provider depends only on the SDK.
- A provider's dependencies stay in that provider.
- Every source and output passes the conformance tests: the kit in `dqstream_sdk::conformance`,
  described in [writing a provider](../writing-a-check.md#the-conformance-kit). Every check has an
  [allocation test](../writing-a-check.md#the-allocation-test): a record costs it no allocation,
  or the test lists the exception.
- The SDK follows semantic versioning; third-party providers need it published on crates.io.
