# Standard provider

The built-in checks, a file source and output that need no external system, and an
[HTTP output](#output-http) and [notifier](#notifier-http) for a program of your own. It is part
of the `dqstream` binary.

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

If the file is replaced, as by a log rotation, or cut short while DQStream reads it, the pipeline
logs that and is reported as `retrying` until DQStream is restarted. Lines that
are still added to a renamed file are read. The records of the window that was not complete are not
checked, also with `idle_timeout`. If there is a position file, move it away before the restart: it
counts the lines of the old file.

## Output: `file`

Appends one result per line, in the format of the [result contract](../../../docs/contracts.md).

```yaml
sinks:
  - kind: file
    path: results.ndjson
```

| Key | Required | Meaning |
|---|---|---|
| `path` | yes | The file to append to; created if it does not exist. No two sinks, position files or state files may be the same file, and DQStream refuses to start if they are, or if it is the file that the pipeline reads |

## Output: `http`

Posts results to an HTTP or HTTPS endpoint, so that a separate program, in any language, can take
them: your own database writer, a bridge to another system. An
[example receiver](#an-example-receiver) is below.

```yaml
sinks:
  - kind: http
    url: https://receiver.example.com/results
    headers:
      Authorization: "Bearer ${RECEIVER_TOKEN}"
    timeout_ms: 5000
```

| Key | Required | Meaning |
|---|---|---|
| `url` | yes | An `http://` or `https://` address, such as `http://localhost:8000/results`. A user name or password in it is refused: use `headers` |
| `headers` | no | Headers sent with every request, as a map of names to texts. Put secrets in [variables](../../../docs/running.md#secrets-and-variables). `Content-Type`, `Content-Length`, `Host`, `Connection` and `Transfer-Encoding` are DQStream's own and are refused. `User-Agent` is `dqstream/<version>` unless set here |
| `timeout_ms` | no | How long one request may take, connecting and the answer included, from 1 to 300000. The default is 10000 |
| `ca_file` | no | A PEM file with the certificates that the server's certificate is checked against, instead of the system's, up to 4 MiB. For `https` only. It is read when DQStream starts |
| `max_results_per_request` | no | The most results in one request, from 1 to 10000. The default is 500. More results are sent in several requests, one after the other |

### The request

A `POST` with `Content-Type: application/json`. The body is an array of one or more
[result messages](../../../docs/contracts.md#result-message):

```json
[{ "schema_version": 1, "id": "cc1f37ef…", "pipeline": "orders-quality", "status": "failed" }]
```

(shortened; every field of the contract is sent). There is no `Idempotency-Key` header: each
result has its own `id`.

### What the answer means

**Answer with a success only once the results are stored.** DQStream commits the positions after
that, and never sends an acknowledged result again. So a receiver that answers `202 Accepted` and
then loses what it queued loses results. The body of the answer is not looked at.

| Answer | Taken as | A required sink | An optional sink and a notifier |
|---|---|---|---|
| Any `2xx` | Stored | The position is committed | Done |
| No answer: not reachable, connection refused or lost, TLS failure, timeout | Passing error | Waits, and sends again | What was sent is dropped and logged |
| `408`, `425`, `429` and every `5xx` | Passing error | Waits, and sends again | What was sent is dropped and logged |
| `401`, `403`, `404`, `410` and every other `4xx`, `3xx` or status | Permanent error | **The pipeline [stops](../../../docs/running.md#when-a-pipeline-stops)** | What was sent is dropped and logged |

- Waiting follows the engine: nothing is read or committed meanwhile, and the wait grows to a
  limit. A `Retry-After` header is not read.
- A request that the receiver refuses would be refused again, which is why `400`, `413` or `422`
  stop the pipeline instead of being tried for ever. A receiver that wants to be asked again
  answers `503`. One that sees a result it already has answers `2xx`: a `409 Conflict` is a
  permanent error and stops the pipeline.
- Redirects are not followed, since a redirect could send the headers, and the results, somewhere
  else. Set `url` to the final address.
- When some requests of a large batch were accepted and a later one fails, all of them are sent
  again. Delivery is at-least-once: remove duplicates by `id`.
- A receiver that limits how often it is called has to take all requests of one batch within one
  period: after a `429` they are sent again from the first one.
- `timeout_ms` is for one request. A required sink that is stopping finishes the batch it is
  sending, which can take that long for each of its requests.
- A TLS failure, such as an expired or unknown certificate, counts as passing, so that replacing
  the certificate on the server is enough. The log says what failed, at every attempt.

### TLS and secrets

With `https`, the server has to show a certificate for the host name in `url`, signed by an
authority the system trusts or one in `ca_file`; TLS 1.2 is the oldest version used. The check
cannot be switched off. On macOS the system's authorities are those of `/etc/ssl/cert.pem`, not the
Keychain: name a company's own authority in `ca_file`. Client certificates are not supported. With `http`, results and headers,
tokens included, cross the network readably: use it only for a receiver on the same host or a
network you trust, such as a container beside DQStream.

The address and the header values are in no error message; a failure names the sink by its place
in the file, such as `sinks[1] (http)`. With `RUST_LOG=debug`, the HTTP library logs the host and
port it connects to, but no path, query or header. Proxy settings from the environment,
such as `HTTPS_PROXY`, are not used.

### An example receiver

It needs only Python. It appends what it gets to a file, and answers `200` after the file is on
disk. It is for trying DQStream on one machine, not for a network. Save it as `receiver.py`, run `RECEIVER_TOKEN=change-me python3 receiver.py`, and start
DQStream with `url: http://127.0.0.1:8000/results` and the same variable.

```python
import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

TOKEN = os.environ["RECEIVER_TOKEN"]
LOCK = Lock()
MOST_BYTES = 16 * 1024 * 1024


class Receiver(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # keeps the connection open between requests
    timeout = 60  # ends a connection that stays silent

    def do_POST(self):
        # Refused before the body is read, so the connection cannot be used again.
        given = self.headers.get("Authorization", "").encode()
        if not hmac.compare_digest(given, f"Bearer {TOKEN}".encode()):
            self.close_connection = True
            return self.answer(401)
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 <= length <= MOST_BYTES:
            self.close_connection = True
            return self.answer(413)
        body = self.rfile.read(length)
        try:
            with LOCK, open("received.ndjson", "a", encoding="utf-8") as file:
                for result in json.loads(body):
                    file.write(json.dumps(result) + "\n")
                file.flush()
                os.fsync(file.fileno())  # stored before the answer says so
        except OSError:
            return self.answer(503)  # DQStream sends it again
        self.answer(200)

    def answer(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()


ThreadingHTTPServer(("127.0.0.1", 8000), Receiver).serve_forever()
```

## Notifier: `http`

Posts the [alerts](../../../docs/running.md#several-sinks-and-notifiers) to an HTTP or HTTPS
endpoint: the results of checks whose `alert.firing` is `true`, and no others. Use it with
`alert_after` on the checks that should alert.

```yaml
notifiers:
  - kind: http
    url: https://alerts.example.com/dqstream
    headers:
      Authorization: "Bearer ${ALERT_TOKEN}"
```

| Key | Required | Meaning |
|---|---|---|
| `url` | yes | An `http://` or `https://` address without a user name or password |
| `headers` | no | Headers sent with every request |
| `timeout_ms` | no | How long one request may take, from 1 to 300000; 10000 by default |
| `ca_file` | no | PEM certificates to check the server against, instead of the system's |
| `max_results_per_request` | no | The most results in one request, from 1 to 10000; 500 by default |

The settings, the [request](#the-request), [TLS and secrets](#tls-and-secrets) and the meaning of
the [answer](#what-the-answer-means) are those of the `http` output. A notifier is never waited
for and tries nothing again: alerts that cannot be delivered are dropped and logged. After a refused
request it goes on with the next one of the batch; after a passing error it drops the rest. It sends the
result messages as they are, so a service that expects its own format, such as a chat webhook,
needs a small receiver in between. The [example receiver](#an-example-receiver) works for alerts
too.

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
2 MiB, or groups nested deeper than 100 levels, is refused when the check is built. What the check costs per record is in
the [benchmarks](../../../docs/benchmarks.md#time-per-record-of-each-check).

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The invalid text ratio is at most `max_invalid_ratio` |
| `failed` | `warning` | The invalid text ratio is above it |
| `error` | `critical` | No text value in the window could be checked |

## Check: `value_type`

The share of values that have another type than expected, for example after a producer starts to
send an amount as text.

```yaml
checks:
  - kind: value_type
    config:
      expected: [number]
      max_violation_ratio: 0.01
```

| Key | Required | Meaning |
|---|---|---|
| `expected` | yes | The accepted types, at least one: `boolean`, `integer`, `number`, `text` and `composite` |
| `max_violation_ratio` | yes | The largest share of values of another type that still passes, from 0 to 1 |

| Type | Values |
|---|---|
| `boolean` | `true` and `false` |
| `integer` | Whole numbers, also those written with a fraction of zero, such as `5.0`: JSON has one type of number, and some producers write whole numbers that way |
| `number` | Every number, whole or not |
| `text` | Strings, also those that hold a number, such as `"5"` |
| `composite` | Objects and lists, which are not told apart |

Numbers that are not whole 64-bit numbers are read as 64-bit floating point numbers. A fraction that
is lost there, as in `4503599627370497.5`, is not seen, and the value counts as an `integer`.

**A missing or null value has no type.** It is left out of the share and never breaks the rule;
[`null_ratio`](#check-null_ratio) limits how many there may be. `details` has the number of values
of each type. There, `number` counts only those with a fraction, since the others are `integer`.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The share is at most `max_violation_ratio` |
| `failed` | `warning` | The share is above it |
| `error` | `critical` | No value of the window has a type: all were missing or null, or no record could be read |

A record whose value has another type breaks the rule of this check, so the result counts it, see
[records that break a rule](../../../docs/running.md#records-that-break-a-rule).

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

- Numbers are counted as `samples`; missing, null, text, boolean and composite values, and NaN, are
  counted as `ignored`. A window with fewer numbers than `min_samples` has status `error`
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

## Record check: `rule`

Judges every record by a condition over several of its fields, written as an expression. It is a
check of a [record](../../../docs/running.md#checks-of-several-fields), listed under `record` and
`fields` instead of `field` and `extract`; the names given there are the names the expression uses.

```yaml
targets:
  - record: order
    fields:
      amount: { mode: json_root, rule: $.payload.amount }
      currency: { mode: json_root, rule: $.payload.currency }
    checks:
      - kind: rule
        name: positive_euros
        config:
          when: currency == "EUR"
          expect: amount > 0
          max_violation_ratio: 0.01
```

| Key | Required | Meaning |
|---|---|---|
| `expect` | yes | The condition that a judged record has to meet |
| `when` | no | Which records are judged: those that meet this condition. All of them if not set |
| `max_violation_ratio` | yes | The largest share of the judged records that may break the rule, from 0 to 1 |

A few more rules, each as the `expect` of a check:

```yaml
targets:
  - record: order
    fields:
      price: { mode: json_root, rule: $.price }
      quantity: { mode: json_root, rule: $.quantity }
      total: { mode: json_root, rule: $.total }
      start: { mode: json_root, rule: $.start_date }
      end: { mode: json_root, rule: $.end_date }
      email: { mode: json_root, rule: $.email }
      phone: { mode: json_root, rule: $.phone }
    checks:
      - { kind: rule, name: total, config: { expect: abs(total - price * quantity) <= 0.005, max_violation_ratio: 0 } }
      - { kind: rule, name: dates, config: { expect: end >= start, max_violation_ratio: 0 } }
      - { kind: rule, name: contact, config: { expect: has(email) || has(phone), max_violation_ratio: 0 } }
```

### Expressions

| Written | Meaning |
|---|---|
| `amount` | The value of the field |
| `12`, `0.5`, `1e6`, `"EUR"`, `'EUR'`, `true`, `false` | A value. In a text, `\"`, `\'`, `\\`, `\n` and `\t` are escapes |
| `==` `!=` `<` `<=` `>` `>=` | Compares two values |
| `currency in ["EUR", "USD"]` | Equals one of the values in the list, which are written out |
| `&&` `\|\|` `!` | And, or, not. `&&` binds more tightly than `\|\|`, and `!` most tightly, so write `!(a > b)` |
| `+` `-` `*` `/` | Computes with numbers. `/` keeps the fraction: `5 / 2` is 2.5 |
| `abs(x)` | A number without its sign |
| `size(x)` | How many characters a text has, in Unicode scalar values |
| `has(field)` | Whether the record has the field and it is not `null` |

- YAML gives a meaning of its own to a value that starts with `!` or a quote, or has ` #` or `: `
  in it. Put such an expression in quotes as a whole, `expect: '!(a > b)'`, or on the lines below
  `expect: >-`, where quotes need no care.
- An expression is read when the pipeline starts. One that cannot be read, uses a name that is not
  among `fields`, uses no field at all, or combines values that never fit, such as a number and
  a text, stops the start, with the place in the message.
- `true`, `false`, `null`, `in`, `has`, `abs` and `size` cannot be names of fields.
- Whole numbers are exact, and `5` equals `5.0`. A whole number that is compared or computed with
  one that has a fraction is taken as a 64-bit floating point number, as every division is. Such
  numbers are rarely exact: compare sums of money with a margin, as `total` above.
- Texts are compared character by character, by code point. **Dates** are texts: `<` and `>` order
  them correctly if all are written the same way, largest unit first and in the same time zone, as
  in `2026-12-23` or `2026-12-23T10:00:00Z`.
- The syntax is a part of that of the [Common Expression Language](https://cel.dev/), but what is
  above is all there is. A rule that needs more can be a [check of your
  own](../../../docs/writing-a-check.md#a-check-of-several-fields), written in Rust.

### Values that cannot be used

A field can be missing, `null`, an object or a list, or of another type than the expression needs,
such as the text `"5"` in `amount > 0`. A comparison or computation with it is **undecided**, and so
is a division by zero. `&&` and `||` are still decided where the other side settles them:
`false && undecided` is false, and `true || undecided` is true.

- An undecided `expect` **breaks the rule**, since the record does not show that it meets it. So a
  producer that starts to send amounts as texts is noticed. To leave such records out, say so
  in `when`, for example `when: has(amount)`.
- An undecided `when` leaves the record out.

`details` has `judged`, the records that `when` selected, `undecided`, those of them that broke the
rule because `expect` was undecided, and, with a `when`, `when_undecided`. `details.extraction` says
for each field how often it was missing, null or composite.

### The verdict

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The share of judged records that break the rule is at most `max_violation_ratio` |
| `failed` | `warning` | The share is above it |
| `error` | `critical` | No record of the window could be read |
| `error` | `info` | No record of the window meets `when` |

The records that break the rule are counted, and named if
[`violations.max_records`](../../../docs/running.md#records-that-break-a-rule) is set. Their values
are never in a result: `violations.include_values` is for checks of a single field.

An expression has at most 4,096 bytes and 64 levels of brackets, signs and computations. It has no
loops, so the time for a record is bounded by its length and by the texts of the record that it
compares or measures, and it allocates nothing.

## Record check: `schema_drift`

The share of records whose fields are not the listed ones: a required field is gone, or there is a
field that nobody listed. When a producer renames `amount` to `total_amount`, one result reports both.

```yaml
targets:
  - record: order
    checks:
      - kind: schema_drift
        config:
          object: $.payload
          required: [id, amount, currency]
          optional: [note]
          max_violation_ratio: 0
          max_names: 20
```

| Key | Required | Meaning |
|---|---|---|
| `object` | yes | The object whose fields are compared: `$` for the record itself, or a path such as `$.payload` |
| `required` | yes | The fields that every record has to have; `[]` for none |
| `optional` | no | Fields that a record may have. A field in neither list is unexpected. Both lists together have at most 1,000 fields |
| `max_violation_ratio` | yes | The largest share of records with other fields that still passes, from 0 to 1 |
| `max_names` | no | How many different unexpected fields of a window the result names, from 0 to 100. The default is 0: they are counted and not named. **A name comes from the data**, so ask for names only if they hold nothing personal |

It needs no `fields`; `record` is a name of your choice, which results report as `target`.

- **Only names are compared.** A field that holds `null` is there; how many nulls are fine is the
  job of [`null_ratio`](#check-null_ratio), and the type that of [`value_type`](#check-value_type).
- **One object, one level.** For a nested object add another check with its own `object`. Two checks
  of a pipeline cannot compare the same object.
- **An object that is absent**, `null` or something else than an object breaks the rule if any field
  is required. It is counted apart, not as a lack of each field.
- A name in the lists is a key, not a path, so a dot in it has no special meaning.
- Its keys are read, as they are when another check looks at one of its fields. So a record with a key
  in it that is not valid UTF-8, or that has half of a surrogate pair as an escape (`"\ud800"`), counts
  as malformed. The values are not read for this check.
- It says what is missing and what is new, not that one was renamed to the other.
- Do not use it on an object whose keys are data, such as `{ "user@example.com": 3 }`: every record
  would break the rule.

`details` has these numbers of records:

| Key | Records |
|---|---|
| `object_absent` | Without the object |
| `missing` | Without each required field, for those that were missing at least once |
| `with_unexpected` | With at least one unexpected field |
| `unexpected` | With each unexpected field that is named |
| `unexpected_not_named` | With an unexpected field that is not in `unexpected` |

For the rename above, in a window of 5,000 records:

```json
{
  "object_absent": 0,
  "missing": { "amount": 5000 },
  "with_unexpected": 5000,
  "unexpected": { "total_amount": 5000 },
  "unexpected_not_named": 0
}
```

The first `max_names` unexpected fields of a window are named. One with a name of more than 100
bytes is not, and of one record at most the first 32 are looked at. If a record has more, the number
of a named field can be too low, and the record counts in `unexpected_not_named`.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The share is at most `max_violation_ratio` |
| `failed` | `warning` | The share is above it |
| `error` | `critical` | No record of the window could be read |

A record with other fields breaks the rule of this check, so the result counts it, see
[records that break a rule](../../../docs/running.md#records-that-break-a-rule).

### How it guesses the next field

Looking up every name of every record would be the slow part of this check. But records of one
producer nearly always have their fields in the same order. So DQStream remembers which field
followed which, and expects the same again:

1. It takes the field that followed the last known one the time before, and compares its name with
   the one in the record. If they are equal, the field is found, without a search.
2. If not, it looks the name up in a table of the listed names. If the name is there, that field is
   expected in this place from now on.
3. If the table does not have it either, nobody listed the field: it is unexpected. What is expected
   next does not change.
4. At the end of the object, each required field that did not come is missing.

With `required: [id, amount, currency]`, for records that come one after the other:

| Record | Its fields | What happens |
|---|---|---|
| 1 | `id`, `amount`, `currency` | Nothing is remembered yet, so a guess is right only by chance; the other names are looked up. The order is remembered |
| 2 | `id`, `amount`, `currency` | Every guess is right: one comparison for each field, no lookup |
| 3 | `id`, `total_amount`, `currency` | `total_amount` is not the expected `amount` and not in the table: unexpected. `currency` is looked up, and expected after `id` from now on. `amount` is missing |
| 4 | `id`, `total_amount`, `currency` | `currency` is found with the first comparison. `total_amount` is looked up again, and is still unexpected |
| 5 | `id`, `amount`, `currency` | `amount` is looked up once, and expected after `id` again |

**A guess never decides a result.** A field counts as found only after its whole name was compared,
and the list is the one you wrote: records 3 and 4 both break the rule, however often they come. The
check does not sample, does not estimate, and does not get used to a change. Only the time depends
on the guess:

- Records in the usual order are the fast case. One record with other fields among a hundred costs a
  lookup or two, there and in the record after it.
- A producer that writes its fields in another order each time makes most guesses wrong. With 100
  fields the check then took about 660 ns for a record instead of about 130; the results are the same.
- What is remembered is one number for each configured field. It is not saved: after a restart the
  first record fills it again.

How this was chosen, and what else was measured, is in the
[design of the schema checks](../../../docs/design/schema-checks.md#ways-to-look-a-key-up).

### Why it does not compare the whole record

The check looks at the objects you name and at nothing below them. That is on purpose:

- **You pay for what you ask for.** The rest of a record is skipped without comparing its names. With
  every level compared, each key of each record would cost time, also in parts that nobody relies on.
- **Some keys are data.** An object such as `{ "user@example.com": 3 }` has other keys in every record.
  A check of the whole record would report each of them as a change, and no list could name them all.
- **Each object has its own limit.** `customer` may be absent in some records while `$.payload` never
  changes. With one check for each, both have their own `max_violation_ratio`, and the result says
  which object changed.
- **The lists are yours.** The check does not learn the shape of a record from the first ones it
  sees: if those were already wrong, it would take the mistake for the rule.

So name the objects whose fields somebody depends on. This notices when `$.payload.customer.surname`
becomes `$.payload.customer.lastname`, which a check of `$.payload` alone does not:

```yaml
targets:
  - record: payload_fields
    checks:
      - kind: schema_drift
        config: { object: $.payload, required: [id, amount, customer], max_violation_ratio: 0 }
  - record: customer_fields
    checks:
      - kind: schema_drift
        config:
          object: $.payload.customer
          required: [name, surname]
          max_violation_ratio: 0
          max_names: 20
```

Objects inside a list, such as each entry of `$.payload.items`, cannot be compared.

## Record check: `unreadable_ratio`

The share of records in a window that could not be read, for example because a producer sends broken
JSON. Every other check judges only the records that were read, so a window with a few of
those left can pass all of them.

```yaml
targets:
  - record: readable
    checks:
      - kind: unreadable_ratio
        config:
          max_unreadable_ratio: 0.01
```

| Key | Required | Meaning |
|---|---|---|
| `max_unreadable_ratio` | yes | The largest share that still passes, from 0 to 1. `0` allows no unreadable record |

It needs no `fields`; `record` is a name of your choice, which results report as `target`.

A record is unreadable if it is not valid JSON, is cut short or has no payload. These are the
records that `records.malformed` of every result counts. A Kafka topic with deletions (tombstones)
has records without a payload, which count as well. The text of a field that no target reads is not
checked for valid UTF-8. A field that is missing or of an unexpected type does not make a record
unreadable.

| Status | Severity | When |
|---|---|---|
| `passed` | `info` | The share is at most `max_unreadable_ratio` |
| `failed` | `warning` | The share is above it, also when no record could be read |

An unreadable record breaks the rule of this check, so the result counts those records and names
them if [`violations.max_records`](../../../docs/running.md#records-that-break-a-rule) is set.

## Guarantees and limits

- The file source and output pass the SDK's [conformance
  kit](../../../docs/writing-a-check.md#the-conformance-kit). Its error cases are an input that is
  missing, a position file that cannot be read or written, an input shorter than the position
  file says, and, for the output, a file that is not a results file. A read or write that fails
  half way through is not in the kit: the provider's own tests cover it.
- The HTTP output passes the conformance kit against a receiver of the tests: a success, `401`
  and `503`, and an address it refuses. The other statuses, timeouts, batches and TLS are in the
  provider's own tests. The notifier has no conformance kit; its own tests cover it.
- The HTTP output returns only after every request was answered with a success, so it relies on
  the receiver to have stored them by then. A request is built in memory and holds at most
  `max_results_per_request` results. At most 64 KiB of an answer is read, and one connection to
  an endpoint is kept open between requests.
- The HTTP output and notifier follow no redirect, use no proxy, and have no client
  certificates.
- The file output returns only after the results are on disk. Positions are committed after
  that, so delivery is at-least-once.
- The results file is created with the first result. A result that a crash left half written is
  removed before the next one is written. A file that does not end with a newline and is not a
  results file is refused at start.
- A line may be at most 16 MiB.
- The position file is replaced in one step, and on Unix its folder is synced too, so that a power
  loss does not leave an empty one. Elsewhere the folder is not synced.
- An input with fewer lines than the position file says were committed stops the pipeline at
  start, since it is not the file that was read before.
- An input that is replaced or cut short while it is read is noticed at its end, when nothing new
  arrives. One that has grown beyond the place that was read by then is not noticed, and outside of Unix
  neither is one that is replaced by a file that is not shorter. While the pipeline is stopped,
  only a file with fewer lines than were committed is noticed.
- A check keeps no records. `null_ratio` and `text_pattern` keep two counters per window,
  `duplicate_ratio` a [bounded](#memory-limit) set of hashes, `numeric_statistics` a fixed
  set of running statistics, `value_type` and `rule` five counters, `unreadable_ratio` two, `schema_drift`
  one per required field and up to 100 names, and `psi_drift` one counter per bin of its baseline, at most 1,000.
- No check allocates for each record: windows of 1,000 and of 4,000 records of a healthy stream
  make as many allocations, which the [allocation test](../../../docs/writing-a-check.md#the-allocation-test)
  of each check shows. A window costs a few, for its message and details.
- The engine counts the records that broke the rule of a check. It keeps their positions only for
  `violations.max_records` of them, none by default, and their values only with
  `violations.include_values`.
