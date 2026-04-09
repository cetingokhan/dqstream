# DQStream

A high-performance, memory-efficient **streaming data quality engine** written in Rust. DQStream runs N concurrent pipelines, each consuming high-volume data from a configurable broker, executing a pluggable set of data quality checks on each batch, and publishing results to an output sink — all with a minimal and bounded memory footprint.

## Features

- **Multi-pipeline concurrency** — each pipeline runs as an independent `tokio` task
- **Parallel check execution** — all checks run concurrently via OS-level threads (`spawn_blocking`)
- **Memory-bounded processing** — raw data is discarded after each batch; only summaries are persisted
- **Pluggable sources & sinks** — Kafka, Redis Streams, Apache Arrow Flight, and more
- **Pluggable quality checks** — PSI drift detection, schema validation, null ratio, statistical analysis
- **Configuration-driven** — define all pipelines, sources, sinks, and checks in YAML
- **Graceful shutdown** — `CancellationToken`-based shutdown; active batches finish before exit
- **Persistent state** — RocksDB stores reference distributions and historical summaries across batches

## Architecture

```
main.rs
 │
 ├─ tokio::spawn ──► PipelineRunner("orders-quality")
 │                    └─ loop { fetch → extract → arrow → checks → publish }
 │
 ├─ tokio::spawn ──► PipelineRunner("events-validation")
 │                    └─ loop { fetch → extract → arrow → checks → publish }
 │
 └─ tokio::signal::ctrl_c() ──► CancellationToken::cancel()
                                  └─ all pipeline loops break via tokio::select!
```

### Workspace Layout

```
core/
├── common/      # DqsError, Check/Source/Sink traits, CheckResult
├── ingestion/   # Source implementations (Kafka, Redis, Flight, …)
├── processor/   # Message classification, field extraction, Arrow conversion
├── checks/      # Built-in Check implementations (PSI, schema, null_ratio, …)
├── state/       # RocksDB — reference distributions, batch summaries
├── output/      # Sink implementations (Kafka, Redis, …)
└── server/      # Binary — bootstrap, config loading, pipeline wiring
```

Dependency flow: `server → {ingestion, processor, checks, state, output} → common`  
Domain crates depend **only** on `common`. They never depend on each other.

## Configuration

DQStream uses two config files.

### `config.toml` — Global settings

```toml
pipelines_path = "pipelines.yaml"

[rocksdb]
path = "./data/rocksdb"
```

Override any key with `DQSTREAM_` environment variables (e.g. `DQSTREAM_ROCKSDB__PATH`).

### `pipelines.yaml` — Pipeline definitions

```yaml
pipelines:
  - name: "orders-quality"
    source:
      kind: kafka
      connection: "localhost:9092"
      topic: "orders"
      group_id: "dqstream-orders"
    sink:
      kind: kafka
      connection: "localhost:9092"
      topic: "dqstream-orders-results"
    processing:
      batch_size: 1000
    targets:
      - field: "amount"
        extract:
          mode: json_root
          rule: "$.payload.amount"
        checks:
          - kind: psi
            config:
              threshold: 0.2
          - kind: null_ratio
            config:
              max_null_ratio: 0.05
      - field: "price"
        extract:
          mode: json_root
          rule: "$.payload.price"
        checks:
          - kind: schema
```

**Extraction modes:**
| Mode | Use case |
|---|---|
| `json_root` | Structured JSON messages — uses a JSONPath-like rule |
| `regex` | Semi-structured or unstructured messages — rule must capture one group |

## Supported Sources & Sinks

| Kind | Broker | Status |
|---|---|---|
| `kafka` | Apache Kafka / Redpanda | Implemented |
| `redis_stream` | Redis Streams | Planned |
| `iggy` | Apache Iggy | Planned |
| `flight` | Apache Arrow Flight | Planned |
| `pubsub` | GCP Pub/Sub | Planned |

## Built-in Quality Checks

| Kind | Description |
|---|---|
| `psi` | Population Stability Index — detects distribution drift vs. reference |
| `null_ratio` | Flags fields exceeding a configurable null/missing value threshold |
| `schema` | Validates field types and structure against a defined schema |

## Per-Batch Data Flow

1. **Ingest** — consume a batch of messages from the source
2. **Classify & Extract** — determine message structure; extract target fields via `json_root` or `regex`
3. **Normalize** — convert extracted values into typed columnar Apache Arrow arrays
4. **Sort & Aggregate** — sort by target field; compute distribution metrics (min, max, percentiles)
5. **Load State** — retrieve reference distribution and historical summary from RocksDB
6. **Run Checks** — execute all registered checks concurrently (one `spawn_blocking` thread per check)
7. **Persist** — update cumulative state in RocksDB; discard raw batch data
8. **Publish** — send all `CheckResult`s as JSON messages to the configured sink

## Getting Started

### Prerequisites

- Rust 2024 edition (`rustup update stable`)
- CMake (required for `rdkafka` and `rocksdb`)
- A running Kafka broker (or adjust `pipelines.yaml` to match your environment)

### Build

```bash
cargo build --release
```

### Run

```bash
cargo run --bin dqstream
```

Logs are controlled via the `RUST_LOG` environment variable:

```bash
RUST_LOG=info cargo run --bin dqstream
```

### Environment Variables

| Variable | Description |
|---|---|
| `DQSTREAM_PIPELINES_PATH` | Override pipeline definitions file path |
| `DQSTREAM_ROCKSDB__PATH` | Override RocksDB storage path |
| `RUST_LOG` | Log level filter (`trace`, `debug`, `info`, `warn`, `error`) |

## Adding a New Check

1. Create `core/checks/src/my_check.rs` and implement `dqstream_common::Check` (synchronous, object-safe).
2. Define a config struct with `#[derive(Deserialize)]`.
3. Register the new `kind` in `core/server/src/check_factory.rs`.
4. Configure it in `pipelines.yaml`:

```yaml
checks:
  - kind: my_check
    config:
      my_threshold: 0.5
```

## Adding a New Source or Sink

- **Source:** implement `dqstream_common::Source` in `core/ingestion/src/`.
- **Sink:** implement `dqstream_common::Sink` in `core/output/src/`.
- Register the new `kind` in the server's factory functions.

## Tech Stack

| Concern | Crate(s) |
|---|---|
| Async runtime | `tokio`, `tokio-util` |
| Data format | `arrow`, `arrow-flight` |
| State storage | `rocksdb` |
| Kafka | `rdkafka` |
| Config | `figment`, `serde_yaml`, `dotenvy` |
| Serialization | `serde`, `serde_json` |
| Error handling | `thiserror`, `anyhow` |
| Logging | `tracing`, `tracing-subscriber` |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
