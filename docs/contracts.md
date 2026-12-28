# Public contracts

What other systems may rely on: the result message and the configuration version. Both are at
version 1. **Until v0.1.0 is released they may still change.**

## Result message

One JSON object per check, per target, per window, described by
[check-result-v1.schema.json](schemas/check-result-v1.schema.json).

| Field | Meaning |
|---|---|
| `schema_version` | `1` |
| `id` | Deterministic, see [Result ID](#result-id) |
| `pipeline` | Pipeline name from the configuration |
| `window.stream` | Topic or stream that was read |
| `window.lane` | [Lane](glossary.md): an ordered part of the stream; a Kafka partition |
| `window.first_position`, `last_position` | Offsets covered, inclusive, as decimal strings |
| `window.record_count` | Records in the window |
| `window.start_time`, `end_time` | Record timestamps in UTC (RFC 3339), or null if the source has none |
| `window.close_reason` | `count`, `duration` or `idle` |
| `target` | The configured field, or the name of the [record](running.md#checks-of-several-fields) for a check of several fields |
| `check.name`, `check.kind` | The check; `name` is unique per target and defaults to `kind` |
| `status` | `passed`, `failed`, or `error` when the check could not decide |
| `severity` | `info`, `warning` or `critical` |
| `observed`, `threshold` | The measured value and the limit, when the check has them |
| `records.evaluated`, `malformed` | Records the check looked at, and records that could not be read: without a payload, cut short, not valid JSON, or with text in a field that some target reads that is not valid UTF-8. Such text in other fields is not looked at |
| `violations` | Optional: the [records that broke the rule](#violations) of the check |
| `alert` | Optional: where a check stands that [alerts after several failing windows](#alerts) |
| `message` | One sentence for people; do not parse it |
| `details` | Extra information of the check; its content is not part of the contract |

For each field, the engine puts `details.extraction` on its results: how many records of the
window lacked the field (`missing`), held `null`, or held an object or array (`composite`). For a
check of several fields it has one such object for each of them, by name.

Positions are strings because some brokers use numbers that JSON cannot hold exactly.
The Kafka output uses `pipeline/lane` as the message key, so the results of a partition stay in order.
A result never contains record payloads, and contains field values only if the pipeline file
[asks for them](running.md#records-that-break-a-rule).

### Violations

Some checks judge single records as well as the window: for `null_ratio`, a record whose field is
missing or `null` breaks the rule, for `duplicate_ratio` one whose value repeats an earlier
one of its window, for `text_pattern` a text value that breaks the pattern or the length
bounds, for `value_type` a value of another type, for `rule` a record that does not meet the
condition, and for `schema_drift` one with other fields than the listed ones. Their results say how many records did, whatever the `status`
of the window, and name them if the pipeline file
[sets a limit](running.md#records-that-break-a-rule).

| Field | Meaning |
|---|---|
| `violations.count` | How many records of the window broke the rule, at least 1 |
| `violations.records` | The first of them in reading order, up to the configured limit; empty unless a limit is set |
| `violations.records[].position` | Position of the record, in the lane of the window |
| `violations.records[].value` | Only if values are asked for, which only a check of a single field can be: what the field held |
| `violations.records[].truncated` | `true` when `value` is the beginning of a longer string; absent otherwise |

`violations` is absent when the check reported no record: none broke its rule, or the check does
not judge single records. Records counted in `records.malformed` are not judged,
except by [`unreadable_ratio`](../providers/standard/docs/index.md#record-check-unreadable_ratio),
whose rule they break.

`value` is a JSON string, number, boolean or `null`. It is absent, also when values are asked for,
if the record had no such field or held an object or an array. A string is cut to at most 128
bytes of UTF-8. A whole number that fits 64 bits is exact, so read it with a parser that keeps
such numbers: many turn those beyond 2^53 into a double, which rounds them. Any other number is
the double precision value the check saw.

### Alerts

The pipeline file can ask a check to alert only after
[several failing windows in a row](running.md#alerts-after-several-failing-windows). Every result
of such a check, a passed one too, has `alert`; results of other checks never do.

| Field | Meaning |
|---|---|
| `alert.consecutive_failures` | Failing windows in a row of this check in this lane, this one included; `0` after a window that passed |
| `alert.firing` | `true` while the check alerts: `consecutive_failures` is at least the number the file asks for |

`status`, `severity` and `message` say what the window did, whether or not it alerts, and every
window is still published. A consumer that tells people about such a check looks at
`alert.firing` instead of `status`. It stays `true` for every further window of the row, so tell
once by noting when it changes. A window with status `error` neither ends the row nor makes it
longer: `alert` is as it was before.

A result delivered again usually has the same `alert`, but it is not guaranteed: an `idle` window
can come out differently when read again, another instance may have read the partition, a count
can [start again](running.md#alerts-after-several-failing-windows) where reading resumes, and
the state file may have been removed.

### Examples

```json
{
  "schema_version": 1,
  "id": "cc1f37ef8b3c25f4cda7ec014ccf25d065816cc433ba2b5efa0ef3a56ec5a1e6",
  "pipeline": "orders-quality",
  "window": {
    "stream": "orders",
    "lane": 0,
    "first_position": "1000",
    "last_position": "1999",
    "record_count": 1000,
    "start_time": "2026-12-17T10:00:00Z",
    "end_time": "2026-12-17T10:01:12Z",
    "close_reason": "count"
  },
  "target": "amount",
  "check": { "name": "null_ratio", "kind": "null_ratio" },
  "status": "passed",
  "severity": "info",
  "observed": 0.01,
  "threshold": 0.05,
  "records": { "evaluated": 1000, "malformed": 0 },
  "violations": { "count": 10, "records": [] },
  "message": "null ratio 0.01 is within 0.05"
}
```

```json
{
  "schema_version": 1,
  "id": "b9cf4690d2bcef010c94a5e3f0192b434fadb273de5ca78d3691b46e22f45103",
  "pipeline": "orders-quality",
  "window": {
    "stream": "orders",
    "lane": 0,
    "first_position": "2000",
    "last_position": "2999",
    "record_count": 1000,
    "start_time": "2026-12-17T10:01:12Z",
    "end_time": "2026-12-17T10:02:30Z",
    "close_reason": "count"
  },
  "target": "amount",
  "check": { "name": "null_ratio", "kind": "null_ratio" },
  "status": "failed",
  "severity": "warning",
  "observed": 0.12,
  "threshold": 0.05,
  "records": { "evaluated": 975, "malformed": 25 },
  "violations": {
    "count": 117,
    "records": [{ "position": "2003", "value": null }, { "position": "2011" }]
  },
  "alert": { "consecutive_failures": 3, "firing": true },
  "message": "null ratio 0.12 is above 0.05"
}
```

```json
{
  "schema_version": 1,
  "id": "13e84633bbe6574008b4b6929cd4c4dca4514b89d73ce7e4c3df18d6cbe5c7b7",
  "pipeline": "orders-quality",
  "window": {
    "stream": "orders",
    "lane": 0,
    "first_position": "3000",
    "last_position": "3999",
    "record_count": 1000,
    "start_time": null,
    "end_time": null,
    "close_reason": "idle"
  },
  "target": "amount",
  "check": { "name": "null_ratio", "kind": "null_ratio" },
  "status": "error",
  "severity": "critical",
  "observed": null,
  "threshold": 0.05,
  "records": { "evaluated": 0, "malformed": 1000 },
  "message": "no record in the window could be read"
}
```

The first example only counts its records, which is the default. The second lists two of its 117
records with their values, as with `max_records: 2` and `include_values: true`: the field of the
record at 2003 held `null`, and the record at 2011 did not have it. It is also an alert: the third
failing window in a row of a check with `alert_after: 3`.

### Result ID

Delivery is at-least-once, so a consumer can receive a result twice and removes duplicates by `id`.
It is the lowercase hexadecimal SHA-256 of these UTF-8 strings joined by the byte `0x1F`:

```
"dqstream.result.v1", pipeline, stream, lane, first_position, last_position, target, check.name
```

The first example is the hash of
`dqstream.result.v1␟orders-quality␟orders␟0␟1000␟1999␟amount␟null_ratio`. Names therefore must not
contain control characters.

The ID identifies a window and a check, not the settings: changing a threshold and reading the same
records again gives the same ID. A window closed because it was idle can cover different records
on replay, and then has a different ID.

### Compatibility

Within version 1:

- **Allowed:** adding an optional field, or adding keys inside `details`. Consumers must ignore
  fields they do not know.
- **Needs version 2:** removing or renaming a field, changing its type or meaning, adding a value to
  `status`, `severity` or `close_reason`, or changing how `id` is computed.

## Baseline file

The distribution a field is expected to have, which the [`psi_drift`
check](../providers/standard/docs/index.md#check-psi_drift) compares every window with. It is a
JSON file described by [baseline-v1.schema.json](schemas/baseline-v1.schema.json), written by
people or by a tool, and read once when the pipeline starts: to use a changed file, restart
DQStream.

```json
{
  "schema_version": 1,
  "kind": "dqstream.baseline",
  "description": "orders, 2026-12-01 to 2026-12-14",
  "created_at": "2026-12-15T09:00:00Z",
  "fields": {
    "amount": {
      "type": "numeric",
      "edges": [10, 20, 50, 100],
      "counts": [1200, 3400, 3100, 1800, 500]
    }
  }
}
```

| Field | Meaning |
|---|---|
| `schema_version` | `1` |
| `kind` | `dqstream.baseline`, so that another JSON file is not taken for a baseline |
| `description`, `created_at` | Optional, for people; checks do not read them |
| `fields` | One distribution per name; a check chooses one with `baseline_field` |
| `fields.*.type` | `numeric`; `categorical` is [planned](https://github.com/cetingokhan/dqstream/issues/38) |
| `fields.*.edges` | Cut points: finite numbers in strictly increasing order, at least one |
| `fields.*.counts` | How many values fell in each bin: one more than `edges`, not all zero |

`k` edges make `k + 1` bins: below the first edge, from each edge up to the next one, and from the
last edge on. A value equal to an edge belongs to the bin above it, and no number falls outside the
bins. Counts are kept rather than shares, so that the file says how many values it was made from.

A file is refused, and the pipeline does not start, if it is larger than 16 MiB, has a
distribution of more than 1,000 bins, has a key it does not know, or breaks one of the rules above.
Within version 1, adding an optional key or a distribution `type` is allowed; anything else needs
version 2.

## Configuration version

The pipeline file starts with its version:

```yaml ignore
version: 1
pipelines:
  - name: orders-quality
    # ...
```

- A file without `version`, or with a version the binary does not support, is refused at start.
- Unknown keys are refused.
- In the settings of a `source`, of a sink under `sinks` or of a notifier under `notifiers`,
  `${NAME}` is taken from the environment; see
  [secrets and variables](running.md#secrets-and-variables).
- `connections` is optional. A `source`, sink or notifier also takes the settings of the
  one its `connection_ref` names; see [named connections](running.md#named-connections).
- Adding an optional key keeps the version. A change that makes a valid file invalid, or gives it
  another meaning, needs a new version. Before 1.0 a minor release may change the format
  without one, as the [changelog](../CHANGELOG.md) says; `sinks` replacing `sink` is such a change.
