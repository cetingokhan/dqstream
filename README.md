# DQStream

> **Status:** This project is under active development. Not all features described here are fully implemented yet.
> See the [development plan](docs/projectplan.en.md) for the current roadmap and progress.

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
      window_size: 1000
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
- Docker + Docker Compose (for the local development environment)

### Build

On Linux/macOS:
```bash
cargo build --release
```

On Windows, CMake and LLVM must be on `PATH` for `rdkafka` and `rocksdb`:
```powershell
$env:PATH = "C:\Program Files\CMake\bin;$env:USERPROFILE\scoop\apps\llvm\current\bin;$env:PATH"
$env:LIBCLANG_PATH = "$env:USERPROFILE\scoop\apps\llvm\current\bin"
cargo build --bin dqstream
```

### Run

```bash
RUST_LOG=info cargo run --bin dqstream
```

### Environment Variables

| Variable | Description |
|---|---|
| `DQSTREAM_PIPELINES_PATH` | Override pipeline definitions file path |
| `DQSTREAM_ROCKSDB__PATH` | Override RocksDB storage path |
| `RUST_LOG` | Log level filter (`trace`, `debug`, `info`, `warn`, `error`) |

---

## Contributing

### Local Development Environment

The `docker-compose.yml` at the project root provides a complete local stack:

| Service | Description |
|---|---|
| `kafka` | Single-node Kafka in KRaft mode (no Zookeeper), exposed on `localhost:9092` |
| `topic-init` | One-shot container that creates all topics defined in `pipelines.yaml` |
| `kafka-publisher` | Rust binary that continuously publishes test messages to the `orders` topic |
| `kafka-ui` | Web UI for inspecting topics and messages at http://localhost:8080 |

Start the full stack:
```bash
docker compose up -d
```

Follow logs of a specific service:
```bash
docker compose logs -f kafka-publisher
docker compose logs -f kafka
```

Stop and remove all containers and volumes:
```bash
docker compose down -v
```

#### Publisher Configuration

The `kafka-publisher` service behaviour is controlled via environment variables in `docker-compose.yml`:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKERS` | `kafka:29092` | Kafka bootstrap address (inside Docker network) |
| `PUBLISH_TOPIC` | `orders` | Target topic (`orders` or `events`) |
| `PUBLISH_RATE` | `5` | Messages per second |
| `PUBLISH_COUNT` | `0` | Stop after N messages; `0` = run indefinitely |
| `PUBLISH_NULL_RATIO` | `0.05` | Fraction of messages with null payload fields |

#### First-time Setup

1. Clone the repository and enter the project directory.
2. Start the local stack: `docker compose up -d`
3. Verify Kafka is healthy: `docker compose ps`
4. Watch test messages arrive: `docker compose logs -f kafka-publisher`
5. Run the dqstream engine against the local Kafka:
   ```bash
   RUST_LOG=info cargo run --bin dqstream
   ```
6. Inspect topics and messages in the Kafka UI at http://localhost:8080

### Workspace Layout

Each concern lives in its own crate under `core/`. Adding a feature typically touches one crate and the server wiring:

| Crate | Package | Extend when… |
|---|---|---|
| `core/common` | `dqstream_common` | Adding a new trait or shared type |
| `core/ingestion` | `dqstream_ingestion` | Adding a new broker source |
| `core/output` | `dqstream_output` | Adding a new broker sink |
| `core/checks` | `dqstream_checks` | Adding a new data quality check |
| `core/processor` | `dqstream_processor` | Changing field extraction or Arrow conversion |
| `core/state` | `dqstream_state` | Changing persistence logic |
| `core/server` | `dqstream_server` | Wiring new sources, sinks, or checks |

Domain crates depend **only** on `dqstream_common`. They must never import each other.

### Running Tests

```bash
cargo test --workspace
```

### Linting

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
```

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
