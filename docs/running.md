# Running DQStream

## Installing

Releases are listed on [GitHub](https://github.com/cetingokhan/dqstream/releases).

- **Kubernetes:** the [Helm chart](../deploy/helm/dqstream/README.md), from `0.1.0-rc.2` on.
- **Container:** `ghcr.io/cetingokhan/dqstream:<version>`. Mount your pipeline file at
  `/etc/dqstream/pipelines.yaml` and pass the passwords it needs as environment variables.
  [Health probes](#health) answer on port 9000. `:<major>.<minor>` follows the patches of a minor
  version. There is no `latest`: before 1.0 a minor version may change the configuration or the
  results. A release candidate (`<version>-rc.<n>`) has only its own tag.
- **Linux server:** the archive of the GitHub release holds the binary, a systemd unit and
  `INSTALL.md`. It needs glibc 2.34 or newer.
- **Mac, to try it:** the `macos-amd64` archive, built for Intel, from `0.1.0-rc.2` on. It needs
  macOS 13 or newer; `INSTALL.md` says how to start a program that Apple has not signed. There is
  no archive for Apple silicon for now; use the container image there.

Or build from the sources:

```bash
docker build -t dqstream .
```

## Command line

```text
dqstream [--config <file>]          run the pipelines until Ctrl+C or SIGTERM
dqstream check [--config <file>]    check the configuration, then exit
dqstream profile <source file>      propose a pipeline for a stream
dqstream --version
```

`check` reads the configuration and builds every pipeline without reading a record, joining a
consumer group or writing a file, so it can run next to a running instance. It does not check
that brokers, topics or passwords are right. A Kafka client starts connecting to its brokers as
soon as it exists, so brokers may log connection attempts from `check`.

[`profile`](#proposing-a-pipeline) samples a stream and writes a pipeline file to start from.

The exit code is 0 after a clean stop or a valid check, 2 for a command line that is not
understood, and 1 otherwise, also when no pipeline is left running.

## Proposing a pipeline

`dqstream profile` reads a sample of a stream and writes a pipeline file with checks for the fields
it found, and a [baseline](contracts.md#baseline-file) for those that hold numbers. It needs a file
with the settings of the source, which are what follows `source:` in a pipeline file:

```text
kind: kafka
connection: localhost:9092
topic: orders
group_id: dqstream-orders
```

```bash
dqstream profile source.yaml
```

It prints what it found and writes `profile/pipelines.yaml` and `profile/baseline.json`, and
never overwrites a file. `--output <folder>` names another folder, and `--records <number>` how
many records to read at most, 10,000 if not set. It ends earlier when nothing has arrived for
5 seconds, or a minute after the first record, and fails when nothing arrives for a minute.

What it proposes:

| Check | For | With |
|---|---|---|
| `unreadable_ratio` | The records | One and a half times the share seen, plus 0.01 |
| `null_ratio` | Every field | The same, from the share of records without a value |
| `psi_drift` | Fields with at least 500 numbers, except those that only grow or are whole numbers that never repeat, as counters, times and identifiers do | `max_psi: 0.25`, against up to 10 bins that each hold about as many of the sampled numbers |

**Review the file before you rely on it.** The thresholds follow the sample, which may be from a
bad day. Check them, and add what only you know: conditions between fields, patterns,
a [`state_file`](#alerts-after-several-failing-windows). The results go to the file
`results.ndjson`. The file was checked as `dqstream check` does before it was written; its paths
are relative to the folder that `profile` ran in.

- Nothing is committed: a pipeline with the same `group_id` starts where the profile did. That is
  the last committed offset, or the earliest record if the group is new. While it runs, the
  profile is a member of that group, so give it a group that no running pipeline uses.
- The sample is the first records it is given, so on Kafka the oldest ones that are kept.
- At most 100 fields are looked at, and of each at most 10,000 numbers are kept, chosen at random.
  Fields inside lists cannot be checked and are left out. A record is read into memory as
  a whole.
- `${NAME}` works as in a pipeline file and is written to the proposal as it is. A password
  written out in the source file is written out in the proposal as well. `connection_ref` does not
  work, since there is no pipeline file.
- The baseline has cut points taken from the numbers of the stream. No text of a record is in
  what it writes or prints, but the names of the fields are.

## Configuration

Two files: the settings of the process, and the pipelines.

| `config.toml` | Environment variable | Default | Meaning |
|---|---|---|---|
| `pipelines_path` | `DQSTREAM_PIPELINES_PATH` | `pipelines.yaml` | The [pipeline file](contracts.md#configuration-version) |
| `health_address` | `DQSTREAM_HEALTH_ADDRESS` | not set | Where to answer [health probes](#health) |
| `metrics_address` | `DQSTREAM_METRICS_ADDRESS` | not set | Where to serve [metrics](#metrics) |
| `memory_budget_mib` | `DQSTREAM_MEMORY_BUDGET_MIB` | not set | The [memory budget](#memory-budget), in MiB |

`config.toml` is read from the working directory if it is there; a file named with `--config` has
to exist. Relative paths are relative to the working directory. A setting in the file that is not in the
table is refused. Environment variables override the file; others with the `DQSTREAM_` prefix are
left alone, since they may be variables of the pipeline file. `RUST_LOG` sets what is logged (`info` by default), and a `.env` file in the working
directory is loaded at start.

### How the pipeline file is read

It is YAML 1.2, read with [oneyaml](https://crates.io/crates/oneyaml). `yes`, `no`, `on` and
`off` are text, `<<` is an ordinary key, and a key written twice in one map is refused. What
may differ from what you expect:

- A number with a leading zero, such as `010`, is the number 10, not text. A setting that expects
  text, such as `group_id` or a password, then refuses it: write `"010"`. The keys of the
  pipeline file itself that take text, such as `name`, keep it as written.
- A byte order mark at the start of the file is accepted.
- A file over 16 MiB, and a key or value over 1 MiB, is refused.
- Nesting is limited: 128 maps and lists inside each other, and 64 in the parts of the file that
  have a fixed shape. Aliases may not expand a small file into a large one.
- A tag (`!name`) is refused on a key, and on a map or list whose shape is fixed, such as
  `source` or `processing`.

```yaml ignore
# Refused, and what to write instead
group_id: 007         # read as the number 7, where text is expected
group_id: "007"       # text, with its zeros

source: !local        # a tag on a map of a fixed shape
  kind: file
source:
  kind: file

!my_key kind: file    # a tag on a key
kind: file
```

Each pair shows the refused line or lines first. In a whole file, quoting looks like this:

```yaml
version: 1
pipelines:
  - name: 007                   # name is text already: kept as written
    source: { kind: kafka, connection: "localhost:9092", topic: orders, group_id: "007" }   # quoted
    sinks: [{ kind: file, path: results.ndjson }]
    processing: { window_size: 1000 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: "$.amount" }
        checks: [{ kind: null_ratio, config: { max_null_ratio: 0.05 } }]
```

When the file cannot be read, the message says what is wrong, at which line and column, and,
where it is known, the path, such as `pipelines[0].processing.window_size`. It repeats names of
keys, and not the values, which may be secrets.

## Memory budget

```toml
memory_budget_mib = 128
```

With a budget, DQStream estimates before it starts the most memory the settings of all pipelines
can need, and refuses to start, and `dqstream check` fails, if that is more. The message says what
needs how much. Without a budget, nothing is estimated.

**The budget is a check of the settings, not a limit on the process.** DQStream does not watch its
memory or hold itself to the figure. To enforce a limit, set one on the container or the service,
with room above the estimate.

How many partitions a topic has is not known at start. The start is refused if the budget does not
hold one partition for each [worker](#several-workers) of each pipeline. If it does, the log says how many partitions for each
pipeline it holds (`partitions_that_fit`), and a pipeline that reads more of them warns once.

The estimate adds up:

| Part | What is counted |
|---|---|
| The program | 16 MiB, once. An allowance, rounded up from the [measured](benchmarks.md) 14 to 18 MiB of one pipeline with 3 partitions at a steady load |
| Kafka source | 16 MiB of read-ahead for each pipeline, or 4 MiB for each worker if that is more; for each partition 1 MiB of one fetch and 0.5 MiB of what the client keeps, an allowance from the measurement below |
| File source | Its read buffer of 256 KiB |
| Kafka sink | 4 MiB of messages on their way |
| `http` sink or notifier | 2 MiB for its connection and certificates, an allowance that was not measured |
| `duplicate_ratio` | For each partition and configured check, the set of hashes of at most `max_distinct_values` or `window_size` values, whichever is less: about 1.7 MiB for 100,000 |
| `text_pattern` | For each partition and configured check, 4 MiB, an allowance from the limits set on the pattern's program and cache. A simple pattern takes far less; a very large one may take more |
| `psi_drift`, `null_ratio`, `value_type`, `numeric_statistics`, `unreadable_ratio` | Under 40 KiB for each partition and check |
| `rule` | For each partition and check, what its expressions take: usually under 1 KiB, at most about 128 KiB for two of the greatest length |
| `schema_drift` | For each partition and check, the listed names with 32 bytes more for each, and 136 bytes for each of `max_names`; three times as much for each of its results, on top of the usual |
| [Listed records](#records-that-break-a-rule) | `violations.max_records` of them, or `window_size` if less, for each partition and check |
| [Alert counters](#alerts-after-several-failing-windows) | As many windows as they can remember, and the copy that is saved |
| [Metrics](#metrics) | With `metrics_address` set, for each series 96 bytes and its labels as one line of the response text, nine times: the text that is served, the one being written with room to grow and its copy that is served next, and an older one for each of 4 connections. That is about 1.4 KiB for each series, where the text of one is about 100 bytes. The numbers behind it are counted three times |
| Results | For each worker, those of the windows that 10,000 records can complete, and one more window of each partition, at 4 KiB a result, 1 KiB more for each field if it is about a record, and its listed records; twice, for the copy a sink writes, and 9 times more for each optional sink and notifier, which may have that many batches waiting |

Small windows cost the most in results: with `window_size: 1`, one batch gives 10,000 results for
each check.

It takes every part at its worst at the same time, so a process usually holds less, with
`text_pattern` far less. In backlogs [measured](decisions.md) with a release build, one run each:

| Load | Peak of the process | Estimate |
|---|---|---|
| 3 partitions, `null_ratio`, `duplicate_ratio`, `text_pattern` and `numeric_statistics` | 43 MiB | about 67 MiB |
| 24 partitions, the same checks | 54 MiB | about 272 MiB |
| 24 partitions, `null_ratio` | 64 MiB | about 74 MiB |

With [several workers](#several-workers), on five fields with every check that suits them, the higher
of two runs, as peak / estimate in MiB:

| Partitions | 1 worker | 3 workers | 6 workers |
|---|---|---|---|
| 3 | 52 / 68 | 51 / 71 | 50 / 114 |
| 12 | 81 / 156 | 81 / 160 | 92 / 173 |
| 24 | 91 / 274 | 102 / 278 | 119 / 291 |

A budget can therefore refuse settings that would run in less. The estimate does not cover
everything:

- What the Kafka clients take beyond the read-ahead, the fetches, the queued messages and the
  allowance for each partition: their bookkeeping for each message and broker, and keys and headers.
  With very small records that can be more than the read-ahead itself.
- Records larger than usual: a fetch of one larger than 1 MiB, a line of a file, the text of an
  escaped string while it is read.
- Windows that `window_duration` closes before they are full, which can give more results in one
  batch than counted.
- The copy of the results that a sink with `publish` other than `all` takes from a batch.
- Baseline files, and what the memory allocator keeps or rounds up.
- A provider's source, check or sink that does not say what it holds. DQStream names each in a
  warning.

## Several workers

A pipeline reads and checks in one task, so it is as fast as one processor core. `workers` divides
the partitions of its topic among several:

```yaml
version: 1
pipelines:
  - name: orders-quality
    workers: 3
    source: { kind: kafka, connection: "localhost:9092", topic: orders, group_id: dqstream-orders }
    sinks: [{ kind: file, path: results.ndjson }]
    processing: { window_size: 1000 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: "$.payload.amount" }
        checks: [{ kind: null_ratio, config: { max_null_ratio: 0.05 } }]
```

- The default is 1 and the most is 256. The results are the same with any number, with the same `id`;
  only their order between partitions differs.
- Each worker is a consumer of the same group, so the broker gives it whole partitions. More workers
  than partitions gain nothing: those left over do nothing, and DQStream warns. With 3 partitions,
  2 workers are only as fast as the one that has two of them.
- The workers share the sinks and notifiers. What they have ready at the same time is published
  together, so a required sink that fails holds up all of them.
- They stop and [start again](#when-a-pipeline-stops) together, and [`/readyz`](#health) shows one
  state for the pipeline: `retrying` while any of them is.
- A `file` source has one lane and refuses more than one worker.
- [`alert_after`](#alerts-after-several-failing-windows) counts for the pipeline: a partition that goes
  from one worker to another keeps its count, and so does a restart with another number of workers.

### How many workers

Choose for the busiest time and leave it there:

> `workers` = the partitions of the topic or the processor cores DQStream may use, whichever is less

| Partitions | Cores | `workers` |
|---|---|---|
| 3 | 4 | 3 |
| 12 | 4 | 4, so that each has three partitions |
| 12 | 1 | 1 |

- If one worker keeps up at the busiest time, stay with 1.
- Prefer a number that divides the partitions evenly. The worker with the most partitions is the
  first that falls behind.
- Several instances with the same `group_id` share the partitions, so count the workers of all of
  them against the partitions, and the cores of each against its own workers.
- The number is read at the start and does not follow the load. It need not: a worker without work
  waits and takes next to nothing. At 100,000 records/s, 3 workers took 20 MiB and 0.38 to 0.39
  cores, and 1 took 17 to 18 MiB and 0.35 to 0.37.
- To change it, restart DQStream. It goes on from the last commit.
- In a container, the processor limit counts as the cores. With a request below the limit, quiet
  times reserve no more than they need.

As a guide, with the checks of the [comparison](comparison.md) and 3 partitions, one worker fell behind
at 500,000 records/s, and 3 workers kept up with 1,000,000 on 4 cores, using 2.4 of them
([measurement](decisions.md#several-workers-on-four-cores-1-to-6-workers-tokio-threads-and-allocators-at-a-steady-rate)).
Other checks, fields and record sizes give other figures, so try yours.

## Checks of several fields

A target is either one field, with `field` and `extract`, or several fields of each record that are
looked at together, with `record` and `fields`:

```yaml
targets:
  - record: order
    fields:
      amount: { mode: json_root, rule: $.payload.amount }
      limit: { mode: json_root, rule: $.payload.limit }
    checks:
      - kind: rule
        config:
          expect: amount <= limit
          max_violation_ratio: 0
```

| Key | Meaning |
|---|---|
| `record` | A name of your choice, which results report as `target`. No field or other record of the pipeline has the same one |
| `fields` | Up to 16 fields, each with the name that the checks know it by and the rule that finds it. A name has letters, digits and underscores, does not start with a digit and is at most 100 characters long |
| `checks` | As for a field, but of the kinds that look at several fields. Of the built-in ones these are [`rule`](../providers/standard/docs/index.md#record-check-rule), and [`schema_drift`](../providers/standard/docs/index.md#record-check-schema_drift) and [`unreadable_ratio`](../providers/standard/docs/index.md#record-check-unreadable_ratio), which need no `fields` |

`name`, `violations.max_records` and `alert_after` work as they do for a field. A field can be in
several targets; each record is still read once.

## Records that break a rule

Some checks judge single records. These records break the rule of:

- [`null_ratio`](../providers/standard/docs/index.md#check-null_ratio): the field is missing or
  `null`.
- [`duplicate_ratio`](../providers/standard/docs/index.md#check-duplicate_ratio): the value repeats
  an earlier one of its window.
- [`text_pattern`](../providers/standard/docs/index.md#check-text_pattern): a text value breaks the
  pattern or the length bounds.
- [`value_type`](../providers/standard/docs/index.md#check-value_type): the value has another type
  than expected.
- [`rule`](../providers/standard/docs/index.md#record-check-rule): the record does not meet the
  condition.
- [`schema_drift`](../providers/standard/docs/index.md#record-check-schema_drift): a required field
  is missing, or there is a field that nobody listed.
- [`unreadable_ratio`](../providers/standard/docs/index.md#record-check-unreadable_ratio): the
  record could not be read.

The results count those records, as the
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
| `include_values` | `false` | Whether the result carries what the field held in each listed record; without effect while `max_records` is `0`. Refused for a check of [several fields](#checks-of-several-fields), since no single value broke the rule |

With `include_values`, data of the records leaves the stream they are in: everyone who can read
the results can read those values. Turn it on only if they may.

The listed records of an open window are kept in memory, separately for every partition and every
check, so a high `max_records` costs memory on each of them. It also makes results larger: with
values, a listed record can take about 0.85 KB of a result, so a sink topic whose
`max.message.bytes` was lowered can refuse a long list, which stops the pipeline.

## Alerts after several failing windows

One bad window is often noise. With `alert_after`, a check's results say that it alerts only from
the given number of failing windows in a row:

```yaml
state_file: orders.state.json
targets:
  - field: amount
    extract: { mode: json_root, rule: "$.payload.amount" }
    checks:
      - kind: null_ratio
        alert_after: 3
        config:
          max_null_ratio: 0.05
```

| Key | Where | Meaning |
|---|---|---|
| `alert_after` | a check | Failing windows in a row, at least 1, from which its results are alerts |
| `state_file` | a pipeline | Where the count is kept across restarts. Needed if a check has `alert_after`, and not used otherwise. No other pipeline, sink or position file may write it |

Every window still gives a result. Whoever reads the results acts on
[`alert.firing`](contracts.md#alerts), or a [notifier](#several-sinks-and-notifiers) is given the
results that alert.

- Every [partition](glossary.md) counts on its own, as it has its own windows.
- A passed window starts over. A window the check could not decide (`error`) changes nothing:
  the count stays, and a check that was alerting still does.
- A window that is read again, after a restart, a failed commit or a rebalance, counts once. An
  `idle` window can cover other records when it is read again, and counts as it then comes out.
- Only the latest committed windows are remembered. A lane rewound further back than that, for
  example by resetting the offsets of the consumer group, starts from zero there.
- While positions cannot be committed, every window since the last commit is remembered, so that
  it counts once when it is read again. The memory for this is bounded: 16,384 windows for each
  partition and check with `alert_after`, and 2,097,152 for a whole pipeline (64 MiB, and at
  worst as much again in room to grow). A pipeline with more than 128 of these pairs gives each
  an equal part of the total. The oldest windows are forgotten first, and a partition read again
  from before what is left starts from zero.
- After a restart, and after a partition was taken away, the count goes on only if reading
  resumes right behind a counted window. If it resumes further on, windows were missed, and the
  count starts from zero: a late alert is better than a false one.
- A topic whose offsets have gaps, through transaction markers or compaction, and a file with
  blank lines, can therefore start a count again at such a restart, although nothing was missed.
- Records that are skipped while a partition is being read, such as those retention deletes
  before they are reached, are not noticed.

### The state file

It is a small JSON file, written after results are published and before positions are committed,
so every batch of completed windows costs a write to disk. It is replaced in one step, through
`<state_file>.tmp`, so a crash leaves the previous one. While it cannot be written, the pipeline
waits and commits nothing, as when results cannot be published: the source stands by, and
stays in its consumer group.

- A count belongs to the field and the name of its check. Renaming either starts it again.
- A pipeline that cannot write the file stops when it starts, before it reads anything.
- Each pipeline needs its own file, in a folder that exists and that DQStream can write to. A
  relative path is relative to the working directory, which under the systemd unit is
  `/var/lib/dqstream`. In a container, put it on a volume, or it is lost with the container.
- A pipeline whose file is damaged, or was saved by a pipeline of another name or topic, stops
  and says so. It does not quietly start from zero.
- Delete the file, while DQStream is stopped, to count from zero.
- It assumes a single instance. A second one reading the same consumer group counts only the
  partitions it reads.

## Several sinks and notifiers

No two parts may write the same file: DQStream refuses to start when file sinks, position files,
state files or their `.tmp` files of one or several pipelines resolve to one path. It does not see
hard links. A sink may not write to the file, or the Kafka topic, that its own pipeline reads
either. Kafka brokers that are listed differently in the two places are not recognized as the same.

`sinks` is a list, and a pipeline writes every result to each of its sinks. A sink is
**required** unless it says `required: false`:

```yaml
sinks:
  - { kind: file, path: results.ndjson }
  - { kind: file, path: archive.ndjson, required: false }
  - { kind: file, path: failures.ndjson, required: false, publish: failed }
```

Notifiers are listed the same way, under `notifiers`. The built-in one is
[`http`](../providers/standard/docs/index.md#notifier-http), which posts the alerts to a program
of your own; the same provider has an
[`http` sink](../providers/standard/docs/index.md#output-http).

```yaml
notifiers:
  - { kind: http, url: "http://localhost:8000/alerts" }
```

- A pipeline waits for its required sinks, and needs at least one. While one of them cannot store
  the results, nothing is read and nothing is committed; only the sinks that have not stored them
  yet are tried again, after a growing wait. Reading goes on when all have.
- `publish` says which results a sink is given: `all`, the default, or `failed`, or `problems`,
  which also takes the results of checks that could not decide (`status: error`). It works for
  every kind of sink. When nothing is left, the sink is not called: a window with only passing
  results is not written, and its position is committed as usual. The results keep their `id`.
- A sink that takes only failures writes nothing while everything passes, and nothing either when
  DQStream has stopped. Watch the [health endpoint](#health) to tell the two apart.
- It looks at `status`, not at `alert.firing`: with `alert_after`, a failed window that does not
  alert yet still reaches it. A notifier is still given only what fires.
- An optional sink and a notifier are never waited for. Each has a queue of 8 batches of
  results, which hold violation records and their values if the file asks for them. One that
  cannot keep up loses what does not fit, and one that fails loses what it was given. The
  pipeline logs it, at most once in 30 seconds for a queue that is full. Nothing is tried again,
  and a restart does not give them what they missed.
- When the pipeline stops, they get 5 seconds to take what is queued and to finish the call they
  are in. What is left after that is lost.
- They are given the results after the required sinks have stored them. After a crash a window is
  read again, so the same result, with the same `id`, may reach them twice.
- A **notifier** is given only the results of checks that alert, that is, those whose `alert`
  says `firing: true` (see
  [alerts after several failing windows](#alerts-after-several-failing-windows)), and is not
  called for the rest.
- The old `sink:` key is gone: write a list, with one entry, under `sinks:`.

## Named connections

Settings that several sources, sinks and notifiers share can be declared once, under
`connections` at the top of the pipeline file, and referred to by name with `connection_ref`:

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
    sinks: [{ kind: kafka, connection_ref: main, topic: dqstream-orders-results }]
    processing: { window_size: 1000 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: "$.payload.amount" }
        checks:
          - { kind: null_ratio, config: { max_null_ratio: 0.05 } }
```

A connection is a map of settings of a `source`, a sink or a notifier. `connection_ref` adds them to the
settings written next to it, and the provider validates the whole as if it had been written in one
place. In the example, `connection` is the Kafka setting for the brokers and `main` is the name of
the connection.

- `kind` stays with the source, sink or notifier, and a connection cannot refer to another:
  DQStream refuses `kind` and `connection_ref` inside a connection. `required` and `publish` stay
  with the sink in the same way.
- `connection_ref` and, in a sink, `required` and `publish` are reserved setting names: they are
  read by the engine, so no provider has a setting of that name.
- A key is written in one place: DQStream refuses one that is both in the connection and next to
  `connection_ref`. Nothing is merged below that, so `security` is written whole in one of the two.
- A connection holds only settings that everything referring to it accepts, so a `group_id` stays
  with the source.
- `connection_ref` is a name written out, not a variable.
- DQStream refuses a name that is not declared, and a connection that nothing refers to.

## Secrets and variables

In the settings of a `source`, a sink or a notifier, and so also in a [connection](#named-connections),
`${NAME}` stands for the environment variable `NAME`:

```yaml ignore
security:
  password: ${KAFKA_PASSWORD}
```

DQStream refuses to start if a variable is not set. Write `$${` for a literal `${`.

What a variable held is kept out of messages like this:

- When settings are refused, or a source, sink or notifier cannot be created, and the message quotes a value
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

## When a pipeline stops

An error that trying again cannot fix, such as a refused login, stops the pipeline it happens in,
with all its workers. The other pipelines go on, and it is started again from its last committed
position after 10 seconds. If it stops again, the wait doubles each time, up to 5 minutes. After it
ran for 5 minutes, the wait begins at 10 seconds again.

- Each start may write results again, with the same `id`. A `file` source without a `position_file`
  reads its file from the beginning each time.
- Once no pipeline is running, the process exits with code 1, so that its supervisor starts it again.
- A refused login is tried again too. Where failed logins lock an account, a wrong password can keep it
  locked, for whoever else uses it as well: correct it or stop DQStream.
- A pipeline whose Kafka client cannot be created when DQStream starts is skipped, and not tried
  again.

## Health

With `health_address` set, for example `0.0.0.0:9000`, DQStream answers over HTTP:

| Path | Answers 200 | Otherwise |
|---|---|---|
| `/livez` | while the process responds | no answer |
| `/readyz` | while every pipeline is running | 503 |

The body of `/readyz` names each pipeline and its state: `running`, `retrying` (a read, a publish
or writing the state file failed and is tried again, or three commits of positions in a row
failed) or `stopped`, also while it waits to be [started again](#when-a-pipeline-stops).

```json
{"pipelines":{"orders-quality":"running","payments-quality":"retrying"}}
```

A broker that cannot be reached shows as `retrying` only once the client reports it, which takes a
few seconds; after a read error, a pipeline counts as `running` again when records arrive or a
minute passes without another error. The endpoint has no authentication: keep it off public
networks.

## Metrics

With `metrics_address` set, for example `0.0.0.0:9464`, DQStream answers `GET /metrics` on that
address in the Prometheus text format (version 0.0.4). Prometheus, or any other tool that reads
that format, can collect it. Without the setting no port is opened and nothing is counted.

```toml
metrics_address = "0.0.0.0:9464"
```

It needs a port of its own: with the port of `health_address`, DQStream refuses to start and
`dqstream check` fails, unless the two have different IP addresses and neither is `0.0.0.0` or
`::`. Port 0, which lets the system choose, may be given to both. The endpoint has no
authentication and no TLS, and it shows the names of your pipelines, fields and checks: keep it
off public networks. It shows no value of a record and no text of a message.

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `dqstream_build_info` | gauge, always 1 | `version` | The version that runs |
| `dqstream_windows_total` | counter | `pipeline` | Windows whose results were stored |
| `dqstream_records_total` | counter | `pipeline` | Records of those windows |
| `dqstream_malformed_records_total` | counter | `pipeline` | Records of those windows that could not be read |
| `dqstream_check_results_total` | counter | `pipeline`, `target`, `check`, `status` | Stored results of a check, for each `status`: `passed`, `failed`, `error` |
| `dqstream_check_violations_total` | counter | `pipeline`, `target`, `check` | Records that broke the rule of the check |
| `dqstream_check_failed` | gauge, 0 or 1 | `pipeline`, `target`, `check`, `lane` | Whether the last stored window of the lane failed |
| `dqstream_check_observed` | gauge | `pipeline`, `target`, `check`, `lane` | What the check measured in that window |
| `dqstream_check_threshold` | gauge | `pipeline`, `target`, `check` | The limit the check last compared with |
| `dqstream_check_alert_firing` | gauge, 0 or 1 | `pipeline`, `target`, `check`, `lane` | Whether a check with [`alert_after`](#alerts-after-several-failing-windows) alerts |
| `dqstream_last_result_timestamp_seconds` | gauge | `pipeline`, `lane` | When results of the lane were last stored |
| `dqstream_pipeline_state` | gauge, 0 or 1 | `pipeline`, `state` | 1 for the state of the pipeline as `/readyz` names it, 0 for the two others |
| `dqstream_sink_failures_total` | counter | `pipeline`, `sink` | Failed attempts to give results to a sink or a notifier |
| `dqstream_sink_dropped_results_total` | counter | `pipeline`, `sink` | Results an optional sink or a notifier asked for and did not get |
| `dqstream_pipeline_restarts_total` | counter | `pipeline` | Times the pipeline was [started again](#when-a-pipeline-stops) after it had stopped |

The names and labels may change before 1.0.

What is counted, and when:

- A window is counted once every required sink has stored its results, and before its positions
  are committed. If its partition was taken away while the results were stored, it is not
  counted. A window that is read again after a restart or a rebalance is counted again, as
  its results are published again.
- The series and counters are those of the whole pipeline, whatever the number of its
  [workers](#several-workers): nothing is counted for each worker, and a partition has its
  series once, whichever worker reads it.
- `lane` is the partition of a Kafka topic. The series with a `lane` are removed when the
  partition is taken away from this process, and the counters stay. A partition that only
  moves from one worker to another keeps them.
- The series with a `lane` and `dqstream_check_threshold` describe the last stored window. They
  are there from the first window that is stored, and they are removed when the pipeline stops
  or holds no partition any more. After a pipeline is
  [started again](#when-a-pipeline-stops) they are missing until a window closes. While a
  pipeline is `retrying` they keep their last values.
- Counters start from zero when the process starts. They go on when a single pipeline is
  started again.
- The gauges show the last window only: what closed between two scrapes is seen in the counters
  and not in `dqstream_check_observed` or `dqstream_check_alert_firing`. The exact figures of
  every window are in the [results](contracts.md), which have ids.
- `sink` is the place in the pipeline file, such as `sinks[0]` or `notifiers[1]`, so it can be a
  notifier. In a query that matches with `=~`, escape the bracket: `sink=~"sinks\\[.*"`.
- `dqstream_sink_failures_total` counts each attempt that failed: every retry of a required sink,
  and every delivery an optional sink or a notifier refused.
  `dqstream_sink_dropped_results_total` counts results that are lost for an optional sink or a
  notifier: its queue was full, a delivery failed, or the pipeline stopped before they were
  given. Only results its `publish` setting asks for are counted, and for a notifier only
  results whose alert is firing. A required sink has no such series: it is tried until it has
  stored the results, and what a pipeline that stops or a partition that is taken away leaves
  unstored is read again. When a pipeline stops, the batch that was
  being given is counted as dropped, though the receiver may have taken part of it.
- `dqstream_check_violations_total` stays 0 for a check that does not judge single records, such
  as `psi_drift` and `numeric_statistics`, even when it fails.
- `dqstream_check_observed` and `dqstream_check_threshold` have the unit of the check: a ratio
  for most, a PSI for `psi_drift`. A check without a single measure or limit has no such series.
  The limit is the one of the last result that had one, whatever its lane; the built-in checks
  take it from their settings, so it is the same for every lane.

For alerts:

- `dqstream_check_failed` has no series while the last result of the lane is an `error`, so an
  alert on `== 1` ends when a failing check starts to give errors. Watch
  `dqstream_check_results_total{status="error"}` next to it. `psi_drift` gives `error` for every
  window with fewer than `min_samples` values.
- An alert on `dqstream_check_failed == 1` or `dqstream_check_alert_firing == 1` ends and
  begins again when its pipeline is started again, as their series are missing in between.
- `dqstream_last_result_timestamp_seconds` has no series while this process holds no partition
  of the topic, and before the first window of a partition is stored. An alert on its age needs
  `absent()` or `dqstream_pipeline_state` next to it. `max by (pipeline)` gives the newest
  result among the partitions this process holds.
- A pipeline that stops is started again after 10 seconds at first, so its `stopped` state
  often falls between two scrapes. `increase(dqstream_pipeline_restarts_total[15m]) > 0` shows
  it; an attempt to start it that fails is not counted, and leaves the state `stopped`.
- Once no pipeline is running the process exits, and the endpoint goes with it: alert on `up`
  as well.

A pipeline does not wait for a scrape or for its client: the numbers are updated once for each
batch of windows, and the text is written from a copy of them on a thread of its own, at most
once a second. The copy is made while the pipeline cannot add to its numbers, which takes the
time of copying them. Four scrapes are answered at a time and a fifth waits. A client that takes
more than 5 seconds to ask and to read the answer is cut off, and one that sends more than
16 KiB gets no answer.

With C checks, L lanes and S sinks and notifiers, R of them required sinks, a pipeline has at
most `7 + 5C + 3CL + L + 2S - R` series, and the process has one more for its version: 81 for
5 checks, 3 lanes and 1 sink, and 6,210 for 20 checks, 100 lanes and 2 sinks, one of them
optional. A series takes about 100 bytes of the response; what
the [memory budget](#memory-budget) counts for it is more.
