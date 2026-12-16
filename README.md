# DQStream

A memory-efficient **data quality and drift monitor for Kafka**, written in Rust.

> **Status: early development.** One check works end to end: `null_ratio` on JSON fields, per
> partition window, with results published to a Kafka topic. The [plan](docs/projectplan.en.md)
> ([Türkçe](docs/projectplan.tr.md)) describes where it is going.

## Goal

Attach to an existing Kafka topic without changing producers or consumers, and report when data
drifts: null ratio, types, ranges, volume and distribution (PSI). Memory use is meant to be
bounded, [measured and published](docs/benchmarks.md).

## What works today

| Area | State |
|---|---|
| Kafka source and result topic, several pipelines | Works |
| File source and output (newline delimited JSON), without any external system | Works |
| `json_root` field extraction, without building a document tree | Works |
| `null_ratio` check over count windows per partition | Works |
| Offsets committed only after results are published (at-least-once) | Works |
| Your own sources, checks and outputs, compiled in | Works, interfaces may change |
| YAML configuration | Partly validated |
| Other checks, time windows, baselines, alerts, TLS/SASL | Not implemented |

## Getting started

### Prerequisites

- Stable Rust (`rustup`)
- CMake and a C compiler (`librdkafka` is built from source)
- Docker with Docker Compose

### Run

```bash
docker compose up -d
```

```bash
RUST_LOG=info cargo run --bin dqstream
```

The stack starts a single-node Kafka on `localhost:9092`, creates the `orders` topic, publishes
test messages to it and serves [Kafka UI](http://localhost:8080). Remove it, including its data:

```bash
docker compose down -v
```

## Configuration

`config.toml` holds global settings. Environment variables with the `DQSTREAM_` prefix override
it; nested keys are separated by `__`.

| Variable | Description |
|---|---|
| `DQSTREAM_PIPELINES_PATH` | Path of the pipeline definitions file (default `pipelines.yaml`) |
| `RUST_LOG` | Log filter, for example `info` or `debug` |

`pipelines.yaml` defines the pipelines:

```yaml
version: 1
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
      window_size: 1000        # records per partition
    targets:
      - field: "amount"
        extract:
          mode: json_root
          rule: "$.payload.amount"
        checks:
          - kind: null_ratio
            config:
              max_null_ratio: 0.05
```

Each completed window produces one result per check on the sink topic, in the format of the
[result contract](docs/contracts.md).

### Files instead of Kafka

The standard provider reads newline delimited JSON and appends results to a file:

```yaml
    source:
      kind: file
      path: orders.ndjson
      position_file: orders.position   # optional: a restart continues instead of starting over
    sink:
      kind: file
      path: results.ndjson
```

A line counts once it ends with a newline, and the file is followed as it grows. A window
completes only when it has `window_size` records.

### Test publisher

The `kafka-publisher` service is configured in `docker-compose.yml`.

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKERS` | `kafka:29092` | Bootstrap address inside the Docker network |
| `PUBLISH_TOPIC` | `orders` | `orders` or `events` |
| `PUBLISH_RATE` | `5` | Messages per second |
| `PUBLISH_COUNT` | `0` | Stop after N messages; `0` runs forever |
| `PUBLISH_NULL_RATIO` | `0.05` | Fraction of null payload fields |

## Layout

| Crate | Purpose |
|---|---|
| `sdk` | The interfaces providers implement, and the result type |
| `providers/kafka` | The Kafka provider |
| `providers/standard` | The built-in checks, file source and file output |
| `core/processor` | Windows and field extraction, without broker or async code |
| `core/server` | The engine |
| `bin/dqstream` | The `dqstream` binary: engine and official providers |
| `tools/kafka_publisher` | Test data generator |
| `tools/bench` | [Benchmarks](docs/benchmarks.md) |
| `tools/xtask` | Checks run by contributors and CI |
| [`docs/contracts.md`](docs/contracts.md) | Result message and configuration contracts |

## Contributing

Only Docker is needed: `./dqdev all` builds the environment and runs every check. To add a check,
follow [writing a check](docs/writing-a-check.md).

See [CONTRIBUTING.md](CONTRIBUTING.md), the [development guide](docs/development.md),
[project standards](docs/standards.md), [Code of Conduct](CODE_OF_CONDUCT.md) and
[Security Policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE).
