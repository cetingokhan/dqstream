<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/logo-dark.svg">
  <img src="site/logo.svg" alt="DQStream logo: a kingfisher" width="128" height="128">
</picture>

# DQStream

A memory-efficient **data quality and drift monitor for data streams**, written in Rust.

> **Status: early development.** DQStream reads JSON records from a stream broker or a file, runs
> nine built-in checks over windows of them, and writes the results to a broker, to files or over
> HTTP. Apache Kafka is the first broker it supports; others join as [providers](#providers). The
> [plan](docs/projectplan.en.md) ([Türkçe](docs/projectplan.tr.md)) lists what comes next.
>
> This page describes the `main` branch. The newest release is a release candidate,
> [`0.1.0-rc.3`](CHANGELOG.md).

[Website](https://cetingokhan.github.io/dqstream/) ·
[Documentation](https://cetingokhan.github.io/dqstream/docs/)

## Goal

Attach to an existing stream without changing producers or consumers, and report when data
drifts: missing values, duplicates, wrong types, changed fields, broken rules and shifted
distributions today, ranges and volume [next](docs/projectplan.en.md#8-milestones). Memory use is bounded by the settings, and
[measured and published](docs/benchmarks.md).

DQStream is not tied to one broker. The core knows windows, positions and checks, and nothing
about any external system. Every stream system is a **provider**: a crate that adds a source,
an output or both, [compiled into the binary](docs/standards.md#extension-model).

## Providers

| Provider | Offers | State |
|---|---|---|
| [`kafka`](providers/kafka/docs/index.md) | Source and output for Apache Kafka topics | Works |
| [`standard`](providers/standard/docs/index.md) | The built-in checks, a file source and a file output (newline delimited JSON), an HTTP output and notifier | Works |
| Apache Iggy | Source and output | Planned, after v0.1; [a starting point](examples/provider-iggy) is there |
| Redis Streams | Source and output | Open to contributions ([#219](https://github.com/cetingokhan/dqstream/issues/219)); [a starting point](examples/provider-redis) is there |
| Other stream brokers, such as Google Cloud Pub/Sub | Source and output | Open to contributions: one provider crate each |

A system can become a source when its stream splits into ordered parts that can be read again
from a known position. DQStream calls these parts [lanes](docs/glossary.md): a partition in
Kafka, a single lane for a file. To add one, see the [provider design](docs/design/providers.md)
and the [conformance tests](sdk/src/conformance.rs) every source and output must pass.

## What works today

| Area | State |
|---|---|
| Several pipelines, each with its own source and one or more outputs | Works |
| [Several workers](docs/running.md#several-workers) for one pipeline, to use several processor cores | Works with Kafka |
| Stream brokers as source and output, through [providers](#providers) | Works with Kafka |
| File source and output (newline delimited JSON), without any external system | Works |
| [Results](providers/standard/docs/index.md#output-http) and [alerts](providers/standard/docs/index.md#notifier-http) over HTTP, to a program of your own | Works |
| [`rule` check](providers/standard/docs/index.md#record-check-rule): conditions over several fields of a record, written as expressions | Works |
| [`schema_drift` check](providers/standard/docs/index.md#record-check-schema_drift): required fields that are gone, and fields that nobody listed | Works |
| [`unreadable_ratio` check](providers/standard/docs/index.md#record-check-unreadable_ratio): records that are not valid JSON | Works |
| [`dqstream profile`](docs/running.md#proposing-a-pipeline): samples a stream, proposes a pipeline file and writes a baseline | Works |
| `json_root` field extraction, without building a document tree | Works |
| Count, time and idle [windows](#windows), one for each lane | Works |
| [`null_ratio` check](providers/standard/docs/index.md#check-null_ratio): the share of missing and null values | Works |
| [`duplicate_ratio` check](providers/standard/docs/index.md#check-duplicate_ratio): repeated values within one window, in bounded memory | Works |
| [`text_pattern` check](providers/standard/docs/index.md#check-text_pattern): text that breaks a regular expression or length bounds | Works |
| [`value_type` check](providers/standard/docs/index.md#check-value_type): values of another type than expected | Works |
| [`numeric_statistics` check](providers/standard/docs/index.md#check-numeric_statistics): limits on the minimum, maximum, mean, sum and standard deviation of a window | Works |
| [`psi_drift` check](providers/standard/docs/index.md#check-psi_drift): drift of a numeric distribution from a [baseline file](docs/contracts.md#baseline-file), as PSI | Works |
| Positions committed only after results are published (at-least-once), tested by killing the process | Works |
| Lanes that move to another instance: their next reader starts from the committed position | Works; with Kafka, for the [`range` and `roundrobin` assignments](providers/kafka/docs/index.md#when-partitions-move) |
| Encrypted and authenticated broker connections | Works with Kafka: [TLS and SASL](providers/kafka/docs/index.md#tls-and-sasl) (PLAIN, SCRAM); no Kerberos or OAuth yet |
| [Records that break a rule](docs/running.md#records-that-break-a-rule): counted in the results, and listed by position, with values if asked for | Works |
| [Health probes](docs/running.md#health), and `dqstream check` for a configuration | Works |
| [Alerts only after N failing windows in a row](docs/running.md#alerts-after-several-failing-windows), counted across restarts | Works |
| [Optional sinks and notifiers](docs/running.md#several-sinks-and-notifiers), never waited for, and sinks that take only the results that did not pass | Works |
| [Named connections](docs/running.md#named-connections), and [secrets from environment variables](docs/running.md#secrets-and-variables) | Works |
| [A memory budget](docs/running.md#memory-budget): refuse to start if the pipelines can need more, by estimate | Works; it limits nothing while running |
| [Your own sources, checks, outputs and notifiers](docs/building.md), compiled into your own build | Works, interfaces may change |
| [Container image, and archives for Linux and macOS](docs/running.md#installing) | Release candidate |
| [Helm chart](deploy/helm/dqstream/README.md) for Kubernetes | Release candidate |
| YAML configuration, refused with a message when it cannot work | Works |
| [Metrics for Prometheus](docs/running.md#metrics), served by the engine | Works, names may change |
| Checks for ranges, volume and freshness; baselines for text categories; ready-made alerts for services such as Slack | [Planned](docs/projectplan.en.md#8-milestones) |

## Getting started

**On a stream of your own, in ten minutes:** the [quickstart](docs/quickstart.md), with Kafka.

To run a release, without building anything, see [installing](docs/running.md#installing): a
container image, or an archive with a systemd unit for a Linux server. To try `main`, build it
from the sources as below.

### Prerequisites

- Rust through [`rustup`](https://rustup.rs), which installs the version of
  [rust-toolchain.toml](rust-toolchain.toml) by itself
- CMake, a C and C++ compiler, Perl and Make, which build `librdkafka` and OpenSSL from source
- Docker with Docker Compose

### Run the example

It uses Kafka, in containers:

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

`config.toml` holds global settings; a setting it does not know is refused. The variables below
override it.

| Variable | Description |
|---|---|
| `DQSTREAM_PIPELINES_PATH` | Path of the pipeline definitions file (default `pipelines.yaml`) |
| `DQSTREAM_HEALTH_ADDRESS` | Where to answer health probes, such as `0.0.0.0:9000` |
| `DQSTREAM_METRICS_ADDRESS` | Where to serve [metrics for Prometheus](docs/running.md#metrics), such as `0.0.0.0:9464` |
| `DQSTREAM_MEMORY_BUDGET_MIB` | Refuse to start if the pipelines can need more memory by [estimate](docs/running.md#memory-budget) |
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
    sinks:
      - kind: kafka
        connection: "localhost:9092"
        topic: "dqstream-orders-results"
    processing:
      window_size: 1000        # records per lane; in Kafka, a partition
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

Each completed window produces one result per check, written to every sink, in the format of the
[result contract](docs/contracts.md). A result also counts the records that broke the rule of its
check, and [names them](docs/running.md#records-that-break-a-rule), with their values if wanted,
only when the file asks for it.

### Windows

Every [lane](docs/glossary.md) has its own window. A lane is a part of the stream that is read in
order: a partition in Kafka, the whole file for the file source. `processing` says when a window
closes; `window_size` must be set, and the other keys close it earlier.

| Key | The window closes |
|---|---|
| `window_size: 1000` | after this many records |
| `window_duration: 5m` | before the first record this much later than the window's first one |
| `idle_timeout: 30s` | when no record arrived for this long |

- Durations are written like `30s`, `5m` or `1h 30m`.
- `window_duration` goes by record timestamps, so a window closes only when a later record
  arrives; add `idle_timeout` if the last window must not wait. A record that is older than the
  window stays in it.
- Records without a timestamp never end a time window. The file source has none.
- Timestamps come from producers and can be wrong. A record dated `window_duration` or more
  ahead ends the window before it and is the first one of the next, which may then never end by
  duration. `window_size` ends it after that many records at most, which is why
  `window_duration` cannot be set without it.
- `idle_timeout` goes by the clock and is looked at every few seconds. Choose it well above the
  usual gaps: reading the same records again can then give other idle windows.
- A lane that moves to another instance leaves its unfinished window behind, and gets a new one from
  the last committed position. For Kafka, see
  [when partitions move](providers/kafka/docs/index.md#when-partitions-move).

### When something fails

| Failure | What happens |
|---|---|
| The source cannot be read | Tried again, waiting from half a second up to 30 seconds |
| Results cannot be published | Nothing more is read or committed until they are; the source stays connected |
| An error that trying again cannot fix, such as a refused login | That pipeline stops and is [started again](docs/running.md#when-a-pipeline-stops) after a growing wait; the others go on |
| No pipeline is left | The process exits with a non-zero code |
| A record that is not valid JSON, or has no payload | Counted in `records.malformed`, never fatal |

A failed check never stops anything. After a crash or restart, records are read again from the
last published window, so a result can be written twice, with the same `id`.

### Files, without a broker

The standard provider reads newline delimited JSON and appends results to a file. Sources and
outputs of different providers can be mixed, such as a broker as source with a file output:

```yaml
    source:
      kind: file
      path: orders.ndjson
      position_file: orders.position   # optional: a restart continues instead of starting over
    sinks:
      - kind: file
        path: results.ndjson
```

A line counts once it ends with a newline, and the file is followed as it grows. A last result
that a crash left half written is removed at the next start.

### Results and alerts over HTTP

The `http` sink posts results, and the `http` notifier alerts, to a program of your own in any
language:

```yaml
    sinks:
      - { kind: http, url: "http://localhost:8000/results" }
    notifiers:
      - { kind: http, url: "http://localhost:8000/alerts" }
```

A required sink holds the positions back until the program answers with a success. The
[provider page](providers/standard/docs/index.md#output-http) says what every answer means and has
an example receiver.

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
| `providers/standard` | The built-in checks, file source and file output, HTTP output and notifier |
| `core/processor` | Windows and field extraction, without broker or async code |
| `core/server` | The engine |
| `bin/dqstream` | The `dqstream` binary: engine and official providers |
| `tools/kafka_publisher` | Test data generator |
| `tools/bench` | [Benchmarks](docs/benchmarks.md) |
| `tools/xtask` | Checks run by contributors and CI |
| [`examples/custom-build`](examples/custom-build) | A build of your own, with one check added |
| [`examples/provider-iggy`](examples/provider-iggy), [`examples/provider-redis`](examples/provider-redis) | Starting points for two providers; not part of the build |
| `deploy` | The Helm chart, the systemd unit and what a release package is made of |
| `fuzz` | Fuzz targets |
| `site` | The landing page of the website |
| [`docs/contracts.md`](docs/contracts.md) | Result message and configuration contracts |

## Contributing

Only Docker is needed: `./dqdev all` builds the environment and runs every check. To add a check,
follow [writing a check](docs/writing-a-check.md). To add a stream system, write a provider crate
as the [provider design](docs/design/providers.md) describes; the Kafka provider is the example to
follow. To build DQStream with providers of your own, outside this repository, follow
[building your own](docs/building.md).

See [CONTRIBUTING.md](CONTRIBUTING.md), the [development guide](docs/development.md),
[project standards](docs/standards.md), [Code of Conduct](CODE_OF_CONDUCT.md) and
[Security Policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE).

## Trademarks

Apache and the names of Apache projects are trademarks of
[The Apache Software Foundation](https://www.apache.org/). DQStream is an independent project, not
affiliated with or endorsed by the foundation.
