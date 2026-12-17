# Running DQStream

## Installing

Nothing is released yet. From the first release on:

- **Container:** `ghcr.io/cetingokhan/dqstream:<version>`. Mount your pipeline file at
  `/etc/dqstream/pipelines.yaml` and pass the passwords it needs as environment variables.
  [Health probes](#health) answer on port 9000.
- **Linux server:** the archive of the GitHub release holds the binary, a systemd unit and
  `INSTALL.md`. It needs glibc 2.34 or newer.

Until then, build either from the sources:

```bash
docker build -t dqstream .
```

## Command line

```text
dqstream [--config <file>]          run the pipelines until Ctrl+C or SIGTERM
dqstream check [--config <file>]    check the configuration, then exit
dqstream --version
```

`check` reads the configuration and builds every pipeline without reading a record, joining a
consumer group or writing a file, so it can run next to a running instance. It does not connect to
check that brokers, topics or passwords are right.

The exit code is 0 after a clean stop or a valid check, 2 for a command line that is not
understood, and 1 otherwise, also when no pipeline is left running.

## Configuration

Two files: the settings of the process, and the pipelines.

| `config.toml` | Environment variable | Default | Meaning |
|---|---|---|---|
| `pipelines_path` | `DQSTREAM_PIPELINES_PATH` | `pipelines.yaml` | The [pipeline file](contracts.md#configuration-version) |
| `health_address` | `DQSTREAM_HEALTH_ADDRESS` | not set | Where to answer [health probes](#health) |

`config.toml` is read from the working directory if it is there; a file named with `--config` has
to exist. Relative paths are relative to the working directory. Environment variables override the
file. `RUST_LOG` sets what is logged (`info` by default), and a `.env` file in the working
directory is loaded at start.

## Records that break a rule

Some checks judge single records: for [`null_ratio`](../providers/standard/docs/index.md#check-null_ratio),
a record whose field is missing or `null`, and for
[`duplicate_ratio`](../providers/standard/docs/index.md#check-duplicate_ratio), one whose value
repeats an earlier one of its window. Their results count those records, as the
[result contract](contracts.md#violations) describes. They name none of them unless the check is
given a limit, which lists them by [position](glossary.md):

```yaml
checks:
  - kind: null_ratio
    violations:
      max_records: 20
      include_values: false
    config:
      max_null_ratio: 0.05
```

| Key of `violations` | Default | Meaning |
|---|---|---|
| `max_records` | `0` | Most records a result lists, from 0 to 1000; further ones are only counted. `0` lists none |
| `include_values` | `false` | Whether the result carries what the field held in each listed record; without effect while `max_records` is `0` |

With `include_values`, data of the records leaves the stream they are in: everyone who can read
the results can read those values. Turn it on only if they may.

The listed records of an open window are kept in memory, separately for every partition and every
check, so a high `max_records` costs memory on each of them. It also makes results larger: with
values, a listed record can take about 0.85 KB of a result, so a sink topic whose
`max.message.bytes` was lowered can refuse a long list, which stops the pipeline.

## Secrets and variables

In the settings of a `source` or a `sink`, `${NAME}` stands for the environment variable `NAME`:

```yaml ignore
security:
  password: ${KAFKA_PASSWORD}
```

DQStream refuses to start if a variable is not set. Write `$${` for a literal `${`.

## Health

With `health_address` set, for example `0.0.0.0:9000`, DQStream answers over HTTP:

| Path | Answers 200 | Otherwise |
|---|---|---|
| `/livez` | while the process responds | no answer |
| `/readyz` | while every pipeline is running | 503 |

The body of `/readyz` names each pipeline and its state: `running`, `retrying` (a publish or a
read failed and is tried again) or `stopped`.

```json
{"pipelines":{"orders-quality":"running","payments-quality":"retrying"}}
```

A broker that cannot be reached shows as `retrying` only once the client reports it, which takes a
few seconds; after a read error, a pipeline counts as `running` again when records arrive or a
minute passes without another error. The endpoint has no authentication: keep it off public
networks.
