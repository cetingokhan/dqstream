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
| `position_file` | no | Where the last processed line number is kept. The folder must exist and be writable. Two pipelines must not share one, and DQStream refuses to start if they do, or if it is the input file. Without it, a restart reads the file from its beginning |

The file is one lane, and the position of a record is its line number, counted from 0. A line
counts once it ends with a newline. Blank lines are skipped. If the file has fewer lines than the
position file says were committed, for example because it was replaced by a shorter one, the
pipeline stops with an error instead of skipping what is there; move the position file away to
read the file from its start. A line that is still being written does not count. Records have no timestamp, so
`window_duration` never closes a window of this source.

## Output: `file`

Appends one result per line, in the format of the [result contract](../../../docs/contracts.md).

```yaml
sinks:
  - kind: file
    path: results.ndjson
```

| Key | Required | Meaning |
|---|---|---|
| `path` | yes | The file to append to; created if it does not exist. No two sinks, position files or state files may be the same file, and DQStream refuses to start if they are |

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

## Check: `duplicate_ratio`

The share of values in a window that repeat an earlier value of the same window, for a field that
should be unique, such as an order or event ID. Redelivery and producer retries are common causes
of [duplicates](../../../docs/glossary.md).

```yaml
checks:
  - kind: duplicate_ratio
    config:
      max_duplicate_ratio: 0.001
      max_distinct_values: 10000
```

| Key | Required | Meaning |
|---|---|---|
| `max_duplicate_ratio` | yes | The largest share that still passes, from 0 to 1. `0` allows no duplicate |
| `max_distinct_values` | no | How many different values of one window are remembered, from 1 to 10,000,000. The default is 100,000. Set it to at least `window_size` |

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | Every value was compared, and the share is at most `max_duplicate_ratio` |
| `failed` | `warning` | The duplicates found are above `max_duplicate_ratio` |
| `error` | `critical` | The window had no value to compare, or some values could not be compared and the duplicates found are not above `max_duplicate_ratio` |

### What counts

- `observed` is duplicates divided by values. Every appearance of a value after its first one is a
  duplicate, so `a, a, a, b` gives 2 of 4, which is 0.5.
- Values are booleans, numbers and strings. **Missing, null and composite** values (objects and
  lists) are left out of both numbers: two records without an ID are not duplicates of each other.
  `details.extraction` says how many there were, and [`null_ratio`](#check-null_ratio) puts a
  limit on the missing and null ones.
- Values of different types differ: the string `"1"` is not the number `1`. Strings are compared
  exactly, case and spaces included.
- Whole numbers that fit 64 bits are compared exactly. Other numbers are compared as 64-bit
  floating point numbers, so decimals that differ only beyond about 15 significant digits are the
  same. `1` and `1.0` are the same, too.

`details` also has the counts `duplicates`, `over_limit` and `inexact_numbers`.

### Records that are reported

A record whose value is found to repeat an earlier one of its window breaks the rule of this
check. The first appearance of a value does not, so `a, a, a, b` reports the second and third
record. `violations.count` equals `details.duplicates`, also when the window passes. Records
without a value, with a value that could not be compared, or with a missing, null or composite
one are not reported. To have the records named, set
[`violations.max_records`](../../../docs/running.md#records-that-break-a-rule):

```yaml
checks:
  - kind: duplicate_ratio
    violations:
      max_records: 20
    config:
      max_duplicate_ratio: 0.001
```

### What is not found

- **Repeats across windows.** Each window starts empty. A value that comes again after its window
  closed is new, even right after it.
- **Repeats across partitions.** Each [lane](../../../docs/glossary.md) has its own window. With
  Kafka, repeats are compared only if they reach the same partition, for example because the ID is
  the message key.
- Repeats between pipelines, and of a key made of more than one field.

A larger window finds repeats that are further apart, but never those in another partition.

### Memory limit

The check keeps a 64-bit hash of each different value, never the value itself, so long strings
take no more memory than short ones. It keeps at most `max_distinct_values` of them, in every
partition and for every configured check, however large the window is. Memory therefore grows with
this setting, not with the window, and is kept for the following windows. Multiply by the number
of partitions and checks when choosing a large value.

Once the limit is reached, repeats of remembered values are still found, but another value cannot
be told apart from a repeat. Such values count in `over_limit`, and **the window cannot pass**:

- If the duplicates found are already above `max_duplicate_ratio`, it is `failed`, and `observed`
  is the least the share can be.
- Otherwise it is `error`, and `observed` is null.

The same applies to numbers of 2^53 (9,007,199,254,740,992) or more, positive or negative, that are
written with a fraction or an exponent or do not fit 64 bits. They count in `inexact_numbers`:
different numbers of that size can arrive as the same one. Send such IDs as strings.

Two different values have the same hash, and count as a duplicate, with a probability that is
negligible: below one in a billion for a window of 100,000 different values.

## Check: `text_pattern`

Checks text values against a regular expression and optional length bounds. The expression must
match the entire value; values outside either constraint are violations.

```yaml
checks:
  - kind: text_pattern
    config:
      pattern: "[A-Z]{2}-[0-9]{4}"
      min_length: 7
      max_length: 7
      max_invalid_ratio: 0.01
```

| Key | Required | Meaning |
|---|---|---|
| `pattern` | yes | A Rust regular expression that must match the whole text value. It is compiled once when the check is built. `.` does not match a line break unless the expression says `(?s)`; with `(?x)`, end a comment with a line break, or the group that holds the expression is not closed |
| `min_length` | no | The inclusive minimum length in Unicode scalar values |
| `max_length` | no | The inclusive maximum length in Unicode scalar values |
| `max_invalid_ratio` | yes | The largest share of checked text values that may violate the pattern or length bounds, from 0 to 1 |

Only text values are checked. Missing, null, non-text and composite values are ignored; malformed
records never reach the check and remain counted in `records.malformed`. The observed ratio is
invalid text values divided by all text values. If the window has no text value, the result is
`error`. A text value that fails either constraint is a violation regardless of the window's
status. The engine counts those records and names them only if `violations.max_records` is set;
see [records that break a rule](../../../docs/running.md#records-that-break-a-rule).

Length is counted in Unicode scalar values, not UTF-8 bytes or grapheme clusters. The expression
is matched without backtracking, so matching takes time linear in the length of the value for a
fixed expression. The check borrows the text and keeps two counters for the window, and the
matcher a cache of at most 2 MiB. An expression that needs a compiled program of more than
2 MiB, or groups nested deeper than 100 levels, is refused when the check is built. Only the
regular expression's own guarantee is claimed here; no benchmark of this check exists yet.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The invalid text ratio is at most `max_invalid_ratio` |
| `failed` | `warning` | The invalid text ratio is above it |
| `error` | `critical` | No text value in the window could be checked |

## Check: `numeric_statistics`

Checks lower and upper limits for the minimum, maximum, mean, sum and population standard
deviation of numeric values in a window. This judges the window as a whole; it does not report
individual records as violations.

```yaml
checks:
  - kind: numeric_statistics
    config:
      minimum_lower: 0
      maximum_upper: 1000
      mean_lower: 10
      sum_upper: 50000
      standard_deviation_upper: 50
```

| Key | Required | Meaning |
|---|---|---|
| `minimum_lower` | no | Inclusive lower limit for the window's minimum |
| `minimum_upper` | no | Inclusive upper limit for the window's minimum |
| `maximum_lower` | no | Inclusive lower limit for the window's maximum |
| `maximum_upper` | no | Inclusive upper limit for the window's maximum |
| `mean_lower` | no | Inclusive lower limit for the window's arithmetic mean |
| `mean_upper` | no | Inclusive upper limit for the window's arithmetic mean |
| `sum_lower` | no | Inclusive lower limit for the window's sum |
| `sum_upper` | no | Inclusive upper limit for the window's sum |
| `standard_deviation_lower` | no | Inclusive lower limit for the window's population standard deviation |
| `standard_deviation_upper` | no | Inclusive upper limit for the window's population standard deviation |

At least one limit must be set. Each lower and upper limit must be finite, and a lower limit must
not exceed its corresponding upper limit. Standard deviation limits cannot be negative. Missing,
null, non-numeric and composite values are ignored; malformed records never reach the check and
remain counted in `records.malformed`. A window with no numeric value has status `error`. So has
a window in which a value, or a sum or deviation computed from values, is too large to be a finite
number, even if no limit is set for that statistic: one such value leaves no statistic of that window to judge, and nothing is reported for
the other records of it.

The result of a `passed` or `failed` window has `details` with `count` and `outside_limits`, the
names of statistics outside their configured limits; it does not include calculated field values,
so it says which limit is crossed and not by how much. An `error` result has no details. `observed` and `threshold`
are null because there is more than one statistic and limit. Every configured limit is inclusive.
Mean and population standard deviation are updated with Welford's method, and the mean is
compared as it is kept, so it can differ from the sum divided by the count in its last digit; the check keeps a
fixed number of counters per window, whatever its size.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | Every configured statistic is within its limits |
| `failed` | `warning` | At least one configured statistic is outside its limits |
| `error` | `critical` | The window has no numeric value or a statistic is not finite |

## Check: `psi_drift`

Compares the distribution of a numeric field in each window with a
[baseline file](../../../docs/contracts.md#baseline-file), and fails when it has drifted further
than allowed. The measure is the population stability index (PSI): for every bin of the baseline,
the window's share `a` and the baseline's share `e` add `(a - e) × ln(a / e)`. It is 0 for the same
shape, and grows as values move between bins. This judges the window as a whole; it does not
report individual records as violations.

```yaml
checks:
  - kind: psi_drift
    config:
      baseline: baselines/orders.json
      baseline_field: amount
      max_psi: 0.1
      critical_psi: 0.25
      min_samples: 500
```

| Key | Required | Meaning |
|---|---|---|
| `baseline` | yes | The baseline file, relative to the working directory or absolute |
| `baseline_field` | yes | Which distribution of the file to compare with: a key of its `fields` |
| `max_psi` | yes | The largest index that passes, above 0; above it the window fails with `warning` |
| `critical_psi` | no | Above this index a failed window is `critical`; at least `max_psi` |
| `min_samples` | no | Fewest numeric values a window needs for a verdict, at least 1; 100 if not set |

A common reading of the index is: below 0.1 no real change, 0.1 to 0.25 a moderate shift, above
0.25 a large one. Choose `window_size` so that a window holds many more values than the baseline
has bins: on a small window the index is high by chance alone. [Detecting
drift](../../../docs/drift.md) walks through an example, from making the baseline to reading the
results.

- Numbers are counted, NaN included in neither; missing, null, text, boolean and composite values
  are counted as `ignored`. A window with fewer numbers than `min_samples` has status `error`
  with severity `info`, which neither ends nor lengthens a row of
  [failing windows](../../../docs/running.md#alerts-after-several-failing-windows).
- A bin that holds nothing, in the window or in the baseline, counts as a share of 0.0001, so
  that the index stays finite.
- The baseline is read and checked once, when the pipeline starts, and a file that cannot be used
  stops it from starting. Every lane, and every check that names the same file, shares that one
  copy; a file changed while DQStream runs is read only after a restart.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The index is at most `max_psi` |
| `failed` | `warning` | The index is above `max_psi`, and not above `critical_psi` |
| `failed` | `critical` | The index is above `critical_psi` |
| `error` | `info` | The window has fewer numeric values than `min_samples` |

`observed` is the index and `threshold` is `max_psi`. `details` has `samples`, the numbers
counted, `ignored`, and `top_bins`: up to three bins that add the most, each with its `bin`
number, its `lower` and `upper` edge (null where the bin is open) and the `psi` it adds. Field
values are never in a result.

## Guarantees and limits

- The file source and output pass the SDK's [conformance
  kit](../../../docs/writing-a-check.md#the-conformance-kit). Its error cases are an input that is
  missing, a position file that cannot be read or written, an input shorter than the position
  file says, and, for the output, a file that is not a results file. A read or write that fails
  half way through is not in the kit: the provider's own tests cover it.
- The file output returns only after the results are on disk. Positions are committed after
  that, so delivery is at-least-once.
- The results file is created with the first result. A result that a crash left half written is
  removed before the next one is written. A file that does not end with a newline and is not a
  results file is refused at start.
- A line may be at most 16 MiB.
- The position file is replaced in one step, and on Unix its folder is synced too, so that a power
  loss does not leave an empty one. Elsewhere the folder is not synced.
- An input with fewer lines than the position file says were committed stops the pipeline at
  start, since it is not the file that was read before. This is checked only when the pipeline
  starts: an input that is cut short while it runs is not noticed.
- A check keeps no records. `null_ratio` and `text_pattern` keep two counters per window,
  `duplicate_ratio` a [bounded](#memory-limit) set of hashes, `numeric_statistics` a fixed
  set of running statistics, and `psi_drift` one counter per bin of its baseline, at most 1,000.
- No check allocates for each record: windows of 1,000 and of 4,000 records of a healthy stream
  make as many allocations, which the [allocation test](../../../docs/writing-a-check.md#the-allocation-test)
  of each check shows. A window costs a few, for its message and details.
- The engine counts the records that broke the rule of a check. It keeps their positions only for
  `violations.max_records` of them, none by default, and their values only with
  `violations.include_values`.
