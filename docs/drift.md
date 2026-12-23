# Detecting drift

Most checks judge records one by one: is a value missing, a duplicate, outside a range? Data can
also go wrong while every record looks fine on its own. A unit changes, a client sends cents
instead of whole amounts, a campaign moves most orders into one price range. The
[`psi_drift`](../providers/standard/docs/index.md#check-psi_drift) check notices this: it compares
the distribution of a numeric field in each window with a baseline, the distribution you consider
normal.

This page walks through one example from start to end: a baseline is made, a pipeline reads 400
orders in four windows, and each window gets a result.

## How the comparison works

The baseline splits a field's values into bins and counts how many past values fell in each. For
the `amount` of 10,000 past orders:

| Bin | Range | Past orders | Share |
|---|---|---|---|
| 0 | below 50 | 3,000 | 0.30 |
| 1 | 50 to 100 | 4,000 | 0.40 |
| 2 | 100 to 200 | 2,000 | 0.20 |
| 3 | 200 to 500 | 800 | 0.08 |
| 4 | from 500 | 200 | 0.02 |

While a window fills, the check counts its numbers in the same bins. When the window closes, every
bin adds `(a - e) × ln(a / e)` to the population stability index (PSI), where `a` is the window's
share and `e` the baseline's. The index is 0 when the shapes are the same and grows as values move
between bins. Below 0.1 is usually read as no real change, 0.1 to 0.25 as a moderate shift, and
above 0.25 as a large one.

The check judges only the field its target extracts; the rest of the record is never seen. To
watch several fields, give each its own target and check. Each [lane](glossary.md) counts its own
windows.

## 1. Make the baseline

A baseline is a JSON file, described in the [contract](contracts.md#baseline-file). Make it from a
period you trust, here with a short script over past orders:

```python
import bisect, json

edges = [50, 100, 200, 500]
counts = [0] * (len(edges) + 1)
for line in open("past-orders.ndjson"):
    value = json.loads(line).get("amount")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        # A value equal to an edge belongs to the bin above it, as in DQStream.
        counts[bisect.bisect_right(edges, value)] += 1

baseline = {
    "schema_version": 1,
    "kind": "dqstream.baseline",
    "description": "Order amounts, January to March",
    "fields": {"amount": {"type": "numeric", "edges": edges, "counts": counts}},
}
json.dump(baseline, open("baselines/orders.json", "w"), indent=2)
```

The result:

```json
{
  "schema_version": 1,
  "kind": "dqstream.baseline",
  "description": "Order amounts, January to March",
  "fields": {
    "amount": { "type": "numeric", "edges": [50, 100, 200, 500], "counts": [3000, 4000, 2000, 800, 200] }
  }
}
```

[`dqstream profile`](running.md#proposing-a-pipeline) makes such a file from a sample of the stream
itself, with edges chosen from the numbers it finds.

Choose edges that split the past values into roughly equal parts, and keep the number of bins well
below the number of values in a window: on a small window the index is high by chance alone. One
file can hold the distributions of several fields, and checks that name the same file share one
copy of it.

## 2. Configure the check

```yaml
version: 1
pipelines:
  - name: orders
    source: { kind: file, path: orders.ndjson }
    sinks: [{ kind: file, path: results.ndjson }]
    processing: { window_size: 100 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: $.amount }
        checks:
          - kind: psi_drift
            config:
              baseline: baselines/orders.json
              baseline_field: amount
              max_psi: 0.1
              critical_psi: 0.25
              min_samples: 30
```

The baseline is read and checked once, when the pipeline starts. `dqstream check` refuses a file
that is missing, malformed, or lacks the field, before anything is read:

```text
Error: Configuration error: Pipeline 'orders': field 'amount', check 'psi_drift': baseline 'baselines/orders.json': has no field 'price'. It has: [amount]
```

## 3. Read the results

`orders.ndjson` has 400 orders, such as `{"order_id": 1, "amount": 95.9}`. Each group of 100 tells
a different story:

| Window | Records | Numbers per bin | PSI | Status | Severity |
|---|---|---|---|---|---|
| A normal day | 0 to 99 | 29, 40, 21, 8, 2 | 0.0008 | `passed` | `info` |
| A moderate shift towards larger orders | 100 to 199 | 20, 35, 25, 14, 6 | 0.1359 | `failed` | `warning` |
| A unit bug: every amount ten times too large | 200 to 299 | 0, 0, 6, 24, 70 | 8.4799 | `failed` | `critical` |
| 40 numbers, and 60 values that are null, missing, text, `true` or objects | 300 to 399 | 12, 16, 8, 3, 1 | 0.0014 | `passed` | `info` |

The third window's result, shortened to its check part:

```json
{
  "status": "failed",
  "severity": "critical",
  "observed": 8.479870925220439,
  "threshold": 0.1,
  "message": "PSI 8.4799 is above the critical 0.25",
  "details": {
    "samples": 100,
    "ignored": 0,
    "top_bins": [
      { "bin": 1, "lower": 50.0, "upper": 100.0, "psi": 3.316790451076801 },
      { "bin": 4, "lower": 500.0, "upper": null, "psi": 2.417636681812801 },
      { "bin": 0, "lower": null, "upper": 50.0, "psi": 2.401109633538309 }
    ]
  }
}
```

- `top_bins` says where the shape changed: the 50 to 100 range emptied and the range from 500
  filled. A bin that holds nothing counts as a share of 0.0001, so the index stays finite.
- Without `critical_psi`, the same window is only a `warning`: set it when a large shift needs a
  different response than a moderate one.
- The fourth window has 40 numbers. Text such as `"149.90"` is not converted; it is counted in
  `ignored`, with the other 59 values that are not numbers. With the default `min_samples` of 100
  the window gets no verdict: status `error`, severity `info`, no `observed` and no `top_bins`.
- Reading the same records again gives the same index, to the last digit.

## Limits

- Only numeric fields are compared today. Categorical fields are planned
  ([#38](https://github.com/cetingokhan/dqstream/issues/38)).
- Each field is judged on its own; a change in how two fields relate to each other is not seen.
- A changed baseline file is read only after a restart.
