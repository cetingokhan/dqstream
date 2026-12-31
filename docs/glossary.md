# Terms

Words that DQStream uses in a particular sense, in its configuration, its results and its code.

## Reading and writing

| Term | Meaning |
|---|---|
| Pipeline | One configured route: a source, the fields to check, the window, one or more sinks and, if wanted, notifiers. Pipelines run independently of each other |
| Source | Reads records from a stream, such as a topic on a broker, or a file |
| Connection | Settings declared once under `connections` and shared by the sources, sinks and notifiers that name it with `connection_ref`. The Kafka setting `connection` is something else: the list of brokers |
| Sink, output | Where results go. The pipeline file lists them under `sinks`; the code and the provider documentation call the component an output |
| Worker | One of the tasks that share the lanes of a pipeline, set with `workers`: it reads, checks and commits its own. Each lane belongs to one worker at a time |
| Record | One message of the stream: its bytes, its lane, its position and, if the source has one, its time |
| Stream | What a source reads, as results report it: the topic, or the file |
| Lane | An ordered part of a stream that is read and checked on its own. In Kafka it is a **partition**; a file is a single lane |
| Position | The number of a record within its lane. It only grows, and records can be read again from it. In Kafka it is the offset, in a file the line number counted from 0 |
| Commit | Telling the source that everything up to a position is done. It happens only after the results are published |

**Why lane and not partition?** The engine is not tied to one broker. All it needs from a source is an
ordered part with growing positions that can be read again, and systems name that differently. A
word of its own keeps one broker's vocabulary out of the interfaces and the results.

Positions of different lanes cannot be compared with each other.

## Checking

| Term | Meaning |
|---|---|
| Target | What a list of checks looks at: a field with the rule that finds it, or several fields of a record under one name |
| Record check | A check that looks at [several fields](running.md#checks-of-several-fields) of each record together, such as `rule` |
| Expression | A condition over the fields of a record, written in the pipeline file for the [`rule` check](../providers/standard/docs/index.md#record-check-rule). It is a setting, not loaded code |
| Undecided | What a part of an expression comes to if a value it needs is missing, `null` or of another type |
| Extraction | Taking the field out of a record. `json_root` is a path from the root of a JSON record, such as `$.payload.amount` |
| Missing, null, composite | The record has no such field; the field holds `null`; the field holds an object or a list where a value was expected |
| Malformed record | A record that could not be read, such as one that is not valid JSON or has no payload. It is counted, and checked only by `unreadable_ratio` |
| Unexpected field | A field of an object that is in neither list of a [`schema_drift` check](../providers/standard/docs/index.md#record-check-schema_drift). A field that is listed as required and not there is missing |
| Check | A rule that looks at the values of one field, or of several fields of each record, in one window and decides. It keeps a summary, never the records |
| Duplicate | A value that appeared before in the same window, so in the same lane. A result written twice is something else, see [Result ID](contracts.md#result-id) |
| Kind | The name a provider registers a component under, such as `kafka` or `null_ratio` |
| Check name | What tells the checks of one field or record apart. It is the kind unless the configuration says otherwise |
| Violation | A record that breaks the rule of a check that judges single records. A window can pass and still have violations |
| Baseline | A file with the distribution a field is expected to have: counts in fixed bins. A check compares every window with it ([contract](contracts.md#baseline-file)) |
| Bin | A range of values between two cut points (`edges`) of a baseline; the first and the last are open |
| PSI | Population stability index: how far the shares of the bins in a window are from those of the baseline. 0 for the same shape |
| Window | The records of one lane that are judged together. Every lane has its own, so `window_size` is a number of records per lane |
| Close reason | Why a window ended: `count`, `duration` (by record time) or `idle` (nothing arrived, by the clock) |

## Results

| Term | Meaning |
|---|---|
| Result | What one check decided about one field or record in one window; see the [contract](contracts.md#result-message) |
| Status | `passed`, `failed`, or `error` when the check could not decide |
| Severity | How much the result matters: `info`, `warning` or `critical` |
| Observed, threshold | The measured value, and the limit it was compared with |
| Result ID | The same for the same window and check, so that a result delivered twice can be [recognized](contracts.md#result-id) |
| Alert | A result of a check with `alert_after` once at least that many windows in a row have failed ([contract](contracts.md#alerts)) |
| State file | Where a pipeline keeps what has to survive a restart, such as [how many windows in a row have failed](running.md#the-state-file) |
| At-least-once | After a crash or restart a result can be written again, but none is left out |

## Memory

| Term | Meaning |
|---|---|
| Memory budget | A figure set with `memory_budget_mib`, which the estimate of the settings is compared with before the start. It [limits nothing](running.md#memory-budget) while DQStream runs |
| Memory bound | What a check, source, output or notifier says it holds at most; the estimate adds these up |

## Extending

| Term | Meaning |
|---|---|
| Provider | A crate that adds components. It is compiled into the binary, never loaded at run time ([why](standards.md#extension-model)) |
| Component | Something a provider adds: a source, a check, an output or a notifier |
| Engine | The part that runs pipelines. It knows the interfaces, not the providers |
| Stand by | What a source does while results cannot be published or the state cannot be saved: stay connected without handing out records |
| Notifier | Where alerts go, such as an HTTP endpoint: it is given the results of checks that alert, and is never waited for. Listed under `notifiers` in a pipeline |
| Required sink | A sink the pipeline waits for. Listed under `sinks`; one that says `required: false` is optional and is fed from a queue, like a notifier. `publish: failed` or `publish: problems` gives it only the results that did not pass, see [running](running.md) |
| Telemetry, engine event | Later: a way to send the engine's measurements to another system. **Not in the SDK**; [metrics for Prometheus](https://github.com/cetingokhan/dqstream/issues/50) will come from the engine itself |
