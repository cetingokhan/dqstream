# Standard provider

The built-in checks, and a file source and output that need no external system. It is part of
the `dqstream` binary.

## Source: `file`

Reads newline delimited JSON and follows what is appended to the file.

```yaml
source:
  kind: file
  path: orders.ndjson
  position_file: orders.position
```

| Key | Required | Meaning |
|---|---|---|
| `path` | yes | The file to read. It must exist, and is expected to only grow |
| `position_file` | no | Where the last processed line number is kept. Without it, a restart reads the file from its beginning |

The file is one lane, and the position of a record is its line number, counted from 0. A line
counts once it ends with a newline. Blank lines are skipped. Records have no timestamp, so
`window_duration` never closes a window of this source.

## Output: `file`

Appends one result per line, in the format of the [result contract](../../../docs/contracts.md).

```yaml
sink:
  kind: file
  path: results.ndjson
```

| Key | Required | Meaning |
|---|---|---|
| `path` | yes | The file to append to; created if it does not exist |

## Check: `null_ratio`

The share of records in a window in which the field is missing or null.

```yaml
checks:
  - kind: null_ratio
    config:
      max_null_ratio: 0.05
```

| Key | Required | Meaning |
|---|---|---|
| `max_null_ratio` | yes | The largest share that still passes, from 0 to 1 |

A record in which the field is missing or null breaks the rule of this check. The result counts
those records, also when the window passes, and names them only if `violations.max_records` is
set; see [records that break a rule](../../../docs/running.md#records-that-break-a-rule).

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The share is at most `max_null_ratio` |
| `failed` | `warning` | The share is above it |
| `error` | `critical` | No record of the window could be read |

## Guarantees and limits

- The file output returns only after the results are on disk. Positions are committed after
  that, so delivery is at-least-once.
- The results file is created with the first result. A result that a crash left half written is
  removed before the next one is written. A file that does not end with a newline and is not a
  results file is refused at start.
- A line may be at most 16 MiB.
- A check keeps two counters per window, never the records. The engine counts the records that
  broke the rule. It keeps their positions only for `violations.max_records` of them, none by
  default, and their values only with `violations.include_values`.
