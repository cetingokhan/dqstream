# DQStream

A memory-efficient **data quality and drift monitor for Kafka**, written in Rust.

> **Status: early development. DQStream does not run any quality check yet.**
> Today it loads pipeline definitions, consumes the configured Kafka topics and counts windows.
> The [plan](docs/projectplan.en.md) ([Türkçe](docs/projectplan.tr.md)) describes where it is going.

## Goal

Attach to an existing Kafka topic without changing producers or consumers, and report when data
drifts: null ratio, types, ranges, volume and distribution (PSI). Memory use is meant to be
bounded, measured and published.

## What works today

| Area | State |
|---|---|
| Kafka source, several isolated pipelines | Works |
| Graceful shutdown on Ctrl+C and `SIGTERM` | Works |
| YAML configuration | Partly validated |
| Field extraction, checks, baselines | Not implemented |
| Result sink | Not implemented |

Offsets are not committed yet, so every start reads the topic from the beginning.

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

Set `RUST_LOG=debug` to log the partition, offset and size of each message.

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
    sink:                      # read, not used yet
      kind: kafka
      connection: "localhost:9092"
      topic: "dqstream-orders-results"
    processing:
      window_size: 1000
    targets:                   # read, not used yet
      - field: "amount"
        extract:
          mode: json_root
          rule: "$.payload.amount"
        checks:
          - kind: null_ratio
            config:
              max_null_ratio: 0.05
```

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
| `core/processor` | Field extraction (empty) |
| `core/checks` | Quality checks (empty) |
| `core/state` | Persistent state (types only) |
| `core/server` | The engine |
| `bin/dqstream` | The `dqstream` binary: engine and official providers |
| `tools/kafka_publisher` | Test data generator |
| `tools/xtask` | Checks run by contributors and CI |
| [`docs/contracts.md`](docs/contracts.md) | Result message and configuration contracts |

## Contributing

Only Docker is needed: `./dqdev all` builds the environment and runs every check.

See [CONTRIBUTING.md](CONTRIBUTING.md), the [development guide](docs/development.md),
[project standards](docs/standards.md), [Code of Conduct](CODE_OF_CONDUCT.md) and
[Security Policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE).
