# Comparison with other tools

Makes other tools do the same work as DQStream, so that `tools/bench` can measure them all in the
same way. Benchmark tooling only: nothing here is part of DQStream, its build or its release
image, and the engine loads none of it.

| Tool | Version | License | How it runs here |
|---|---|---|---|
| DQStream | this checkout | Apache-2.0 | its release binary, with a pipeline file |
| [Deequ](https://github.com/awslabs/deequ) | 2.1.0 on Spark 3.5.10 | Apache-2.0 | `deequ/Adapter.scala`, Structured Streaming with `foreachBatch`, one process |
| [Stream DaQ](https://github.com/Bilpapster/stream-DaQ) | 2.1.0 on Pathway 0.32.1 | Apache-2.0, Pathway BSL 1.1 | `streamdaq/adapter.py`, a task with tumbling windows |
| [Apache Flink](https://flink.apache.org) | 2.3.1, Kafka connector 5.1.0 | Apache-2.0 | `sql/queries.py`, a standalone cluster with one job manager and one task manager |
| [Arroyo](https://github.com/ArroyoSystems/arroyo) | 0.16.0 | Apache-2.0 or MIT | `sql/queries.py`, its local cluster |

Deequ and Stream DaQ are data quality libraries, each on an engine of another project. Flink and
Arroyo are stream processors without data quality checks: ours are written as SQL for them. Deequ
was made for tables at rest; the windows are the adapter's work, not Deequ's.

## Run it

```bash
./dqdev compare -- scenario load --checks compared --tool arroyo --cores 4 --memory-mib 6144 --window 1
```

`--tool` is `dqstream`, `deequ`, `streamdaq`, `flink` or `arroyo`. The scenarios and other options
are those of [`./dqdev bench`](../../docs/benchmarks.md). Measure one tool at a time on a quiet
machine. `./dqdev compare-down` stops the broker and deletes its data.

The tool gets processors 0 to 3 and the memory you allow, through a control group; the broker and
the driver get the others, `DRIVER_CPUS` (default `4-11`). Making that group needs a **privileged
container**, used for nothing else. The container refuses to run where it would see the control
groups of the whole machine, as privileged pods of some Kubernetes installations do.

## What an adapter does

The driver starts `/opt/<tool>/run` with one argument, a JSON file: the broker, both topics, the
length of the windows, the fields with their checks, and the processors and memory the tool may
use. The adapter reads the input topic from the start and publishes a result message for every
check of every window, as [contracts](../../docs/contracts.md) describes them.

The driver checks every message: each window of each partition once, with the right records, the
right observed value of every check but `numeric_statistics`, and the status `passed` with narrow
limits on all five statistics. A run with a wrong or missing result has no figures.

## Settings

What was tried is in [decisions](../../docs/decisions.md). Every tool gets the same processors and
memory; the settings below are the defaults of the adapters.

| Tool | Setting | Why |
|---|---|---|
| Deequ | a batch every 1,000 ms, `DEEQU_TRIGGER_MS` | sustained more than 500 ms |
| Deequ | 60 s of made-up records before it subscribes, `DEEQU_WARM_UP_SECONDS` | without it Java is still compiling when the load starts, and it never catches up |
| Stream DaQ | waits 500 ms for late records, `STREAMDAQ_LATE_MS` | its clock is shared by all partitions; with 200 ms a run at 50,000 records/s had a wrong result |
| Flink | state on the heap, checkpoints every 10 s, buffers sent after 10 ms, watermarks every 20 ms | small state and low latency |
| Flink | the task manager gets what the limit leaves, `FLINK_TASKMANAGER_MIB` for less | it reserves what it is given, so its memory follows the limit |
| Arroyo | defaults | it closes windows at most once per second of event time |

`--processes 3` runs three of DQStream in one consumer group, all within the same limits: one
process works through a pipeline on one processor.

For `sustainable`, give the upper bound of the search with `--most`. Without it the search starts
from what a tool reaches on a short backlog, and a tool can sustain more on live records.

`load --load 600000` measures only that step of the load test, to repeat it.

## Where the tools mean something else

The adapters make up for these differences, so that all tools answer the same question.

| Check | Deequ | Stream DaQ | Flink and Arroyo |
|---|---|---|---|
| `null_ratio` | 1 − `Completeness` | `MissingFraction`; also counts an empty text as missing | `count(*)` and `count(field)` |
| `duplicate_ratio` | 1 − `Distinctness`, which leaves out null | `DistinctCount` counts null as a value; taken off again | `count(DISTINCT field)` |
| `text_pattern` | `PatternMatch` divides by all rows; filtered to those with a text | `RegexFraction` fails on null and divides by all; null becomes empty, then divided by the texts | regular expression and `character_length` |
| `numeric_statistics` | its five analyzers | a measure of our own: its own take no null | `min`, `max`, `avg`, `sum`, `stddev_pop` |
| `value_type` | a function of ours says which values fit, `satisfies` counts them: its own check of types reads the text `"5"` as a number | a function of ours, and `Sum` | Flink: `flink/Look.java`, and sums; Arroyo: the first character of the value as JSON text |
| `schema_drift` | the same function, and `satisfies` | the same function, and `Sum` | Flink: the same function; Arroyo: `json_object_keys` |

How often a record is parsed for the last two checks differs. The function for Flink reads all
fields, types and names in one pass, because the SQL functions for JSON parse the record again for
each field. Deequ parses twice, once for the values and once for types and names. Arroyo has no
such function here and parses again for each field, which is a part of its cost. None of them names
an unexpected field, as DQStream can.

None of the other tools reports records it could not read; the adapters publish 0 for them.
