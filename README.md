# DQStream

A memory-efficient **data quality and drift monitor for Kafka**, written in Rust.

> **Status: early development.** Two checks work, `null_ratio` and `duplicate_ratio` on JSON
> fields, per partition window, with results published to a Kafka topic. The
> [plan](docs/projectplan.en.md) ([Türkçe](docs/projectplan.tr.md)) describes where it is going.

[Website](https://cetingokhan.github.io/dqstream/) ·
[Documentation](https://cetingokhan.github.io/dqstream/docs/)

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
| `null_ratio` check over count, time and idle windows per partition | Works |
| [`duplicate_ratio` check](providers/standard/docs/index.md#check-duplicate_ratio): repeated values within one window, in bounded memory | Works |
| Offsets committed only after results are published (at-least-once), tested by killing the process | Works |
| [Rebalances](providers/kafka/docs/index.md#when-partitions-move): partitions that are taken away are dropped, and their next reader starts from the committed offset | Works, with the `range` and `roundrobin` assignments |
| [TLS and SASL](providers/kafka/docs/index.md#tls-and-sasl) (PLAIN, SCRAM) for Kafka | Works; no Kerberos or OAuth |
| [Records that break a rule](docs/running.md#records-that-break-a-rule): counted in the results, and listed by position, with values if asked for | Works |
| [Health probes](docs/running.md#health), and `dqstream check` for a configuration | Works |
| Your own sources, checks and outputs, compiled in | Works, interfaces may change |
| YAML configuration, refused with a message when it cannot work | Works |
| Other checks, baselines, alerts, metrics | Not implemented |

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
[result contract](docs/contracts.md). A result also counts the records that broke the rule of its
check, and [names them](docs/running.md#records-that-break-a-rule), with their values if wanted,
only when the file asks for it.

### Windows

Every partition has its own window; results and code call it a [lane](docs/glossary.md).
`processing` says when it closes; `window_size`,
`window_duration` or both must be set.

| Key | The window closes |
|---|---|
| `window_size: 1000` | after this many records |
| `window_duration: 5m` | before the first record this much later than the window's first one; see [skewed timestamps](#skewed-timestamps) |
| `idle_timeout: 30s` | when no record arrived for this long |

- Durations are written like `30s`, `5m` or `1h 30m`.
- `window_duration` goes by record timestamps, so a window closes only when a later record
  arrives; add `idle_timeout` if the last window must not wait.
- Records without a timestamp never end a time window. The file source has none.
- `idle_timeout` goes by the clock and is looked at every few seconds. Choose it well above the
  usual gaps: reading the same records again can then give other idle windows.
- A partition that moves to another instance loses its unfinished window there, and gets a new
  one from the last committed offset; see
  [when partitions move](providers/kafka/docs/index.md#when-partitions-move).

#### Skewed timestamps

Producers have their own clocks, so the timestamps of a partition can be out of order or plainly
wrong. A time window never asks the time of the machine; its end depends only on its records, so
reading them again ends it at the same place.

- **A late record stays in the open window**, however old it is, and does not shorten it.
- **A record dated `window_duration` or more ahead ends the window before it** and is the first
  one of the next. So that this window does not wait for a time that may never come, it also ends
  when at least half of its records are older than its first one and those span
  `window_duration`.
- A window that begins with a record dated far back ends at the next record on time.
- `start_time` and `end_time` of a result are the earliest and latest timestamp in the window, so
  a wrong timestamp shows there, and the two can be further apart than `window_duration`.
- If most records of a partition hold the same time far ahead, its windows do not end by
  duration. Set `window_size` as well if that can happen.

### When something fails

| Failure | What happens |
|---|---|
| The source cannot be read | Tried again, waiting from half a second up to 30 seconds |
| Results cannot be published | Nothing more is read or committed until they are; the Kafka consumer stays in its group |
| An error that trying again cannot fix, such as a refused login | That pipeline stops; the others go on |
| No pipeline is left | The process exits with a non-zero code |
| A record that is not valid JSON | Counted in `records.malformed`, never fatal |

A failed check never stops anything. After a crash or restart, records are read again from the
last published window, so a result can be written twice, with the same `id`.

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

A line counts once it ends with a newline, and the file is followed as it grows. A last result
that a crash left half written is removed at the next start.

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
| `site` | The landing page of the website |
| [`docs/contracts.md`](docs/contracts.md) | Result message and configuration contracts |

## Contributing

Only Docker is needed: `./dqdev all` builds the environment and runs every check. To add a check,
follow [writing a check](docs/writing-a-check.md).

See [CONTRIBUTING.md](CONTRIBUTING.md), the [development guide](docs/development.md),
[project standards](docs/standards.md), [Code of Conduct](CODE_OF_CONDUCT.md) and
[Security Policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE).
