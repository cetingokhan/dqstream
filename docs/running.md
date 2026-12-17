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

## Named connections

Settings that several sources and sinks share can be declared once, under `connections` at the top
of the pipeline file, and referred to by name with `connection_ref`:

```yaml
version: 1
connections:
  main:
    connection: "broker.example.com:9093"
    security:
      protocol: sasl_ssl
      mechanism: SCRAM-SHA-512
      username: dqstream
      password: ${KAFKA_PASSWORD}
pipelines:
  - name: orders-quality
    source: { kind: kafka, connection_ref: main, topic: orders, group_id: dqstream-orders }
    sink: { kind: kafka, connection_ref: main, topic: dqstream-orders-results }
    processing: { window_size: 1000 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: "$.payload.amount" }
        checks:
          - { kind: null_ratio, config: { max_null_ratio: 0.05 } }
```

A connection is a map of settings of a `source` or a `sink`. `connection_ref` adds them to the
settings written next to it, and the provider validates the whole as if it had been written in one
place. In the example, `connection` is the Kafka setting for the brokers and `main` is the name of
the connection.

- `kind` stays with the source or sink, and a connection cannot refer to another: DQStream
  refuses `kind` and `connection_ref` inside a connection.
- `connection_ref` is a reserved setting name in every `source` and `sink`: it is read by the
  engine, so no provider has a setting of that name.
- A key is written in one place: DQStream refuses one that is both in the connection and next to
  `connection_ref`. Nothing is merged below that, so `security` is written whole in one of the two.
- A connection holds only settings that everything referring to it accepts, so a `group_id` stays
  with the source.
- `connection_ref` is a name written out, not a variable.
- DQStream refuses a name that is not declared, and a connection that nothing refers to.

## Secrets and variables

In the settings of a `source` or a `sink`, and so also in a [connection](#named-connections),
`${NAME}` stands for the environment variable `NAME`:

```yaml ignore
security:
  password: ${KAFKA_PASSWORD}
```

DQStream refuses to start if a variable is not set. Write `$${` for a literal `${`.

What a variable held is kept out of messages like this:

- When settings are refused, or a source or sink cannot be created, and the message quotes a value
  as it was given, it shows `${NAME}` there instead. A value that is shortened, split or otherwise
  changed before it is quoted is not recognized. With a very short value, other parts of the
  message that happen to read the same are replaced too.
- A Kafka `password` or `key_password` is not written to a message or a log.
- What names the things that are connected to is shown while DQStream runs, also when it came from
  a variable: broker addresses, topics, consumer groups and file paths appear in logs, and the
  topic or path that is read is part of every [result](contracts.md#result-message). Keep secrets
  in the settings made for them.
- A value written into the file itself, rather than taken from a variable, can be quoted by a
  message that refuses it.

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
