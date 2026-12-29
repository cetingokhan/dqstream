# Schema checks

Status: **built**, 2026-12-27. It is about two checks, whose settings are in the documentation of the
[standard provider](../../providers/standard/docs/index.md#record-check-schema_drift):

- `value_type` ([#30](https://github.com/cetingokhan/dqstream/issues/30)): the share of values of one
  field that have another type than expected.
- `schema_drift` ([#221](https://github.com/cetingokhan/dqstream/issues/221)): records in which an
  expected field of an object is absent, or which have a field that nobody listed.

This page says what a prototype of both measured, which design followed from it, and what was
rejected. Measurements are those of the prototype unless they say otherwise.

## In short

- **`value_type` needs no change to the core.** One byte says which types are accepted, and five
  counters do the rest. It costs about 12 ns for each checked field and keeps less than 100 bytes for
  a window.
- **`schema_drift` needs an addition to the core and to the SDK.** The keys are compared during the
  parse that happens anyway. The extractor expects each key to follow the same key as last time, and
  looks it up in a hash table when it does not.
- **What it costs** for a 1 KB record that matches the list: 38 ns with 5 keys, 47 ns with 20 and
  134 ns with 100. Nothing is allocated for a record, whatever keys it has.
- **Pipelines without the check** are as fast as before: between 1.0% faster and 1.3% slower, with
  the finished code on a server. Where the program lies in memory matters more than that, see
  [below](#pipelines-without-the-new-checks).
- **The two checks are separate** and share no code.

## What the code allowed before

- A `Check` gets the `Value` of its field, which already says the type. `Composite` stands for an
  object or a list and does not tell them apart.
- The `Extractor` skips every key that is on no configured path, and nobody learns that it was there.
- A `RecordCheck` gets at most 16 values (`MAX_RECORD_FIELDS`). A list of 100 fields does not fit, and
  raising the limit would cost every record check, because the values are on the stack.

## Measurements

Apple M2 Pro, 12 processors; the development container with rustc 1.100.1 and the release profile;
one thread; 2026-12-26; commit `a541ee0`. Nothing else heavy ran. The load average of the
container was 1.0 to 1.7 between the parts of the final run, and 4.3 at its start, left over from
the tests before it.

### Baseline

`./dqdev bench -- core`, median of 5 runs of 3 million records:

| Checks on 5 fields | ns per record |
|---|---|
| `null_ratio` | 334 (334 to 344) |
| `null_ratio` and `duplicate_ratio` | 508 |
| `null_ratio` and `text_pattern` | 402 |
| `null_ratio` and `numeric_statistics` | 387 |
| `null_ratio` and `psi_drift` | 410 |
| All of these | 639 |
| `null_ratio` and a rule over three fields | 407 |

### Pipelines without the new checks

`dqstream_bench core` with one run of 1 million records for each row (`RUNS` and `RECORDS` in
`tools/bench/src/core_speed.rs`), started six times for each version, in alternation. Median, with
the lowest and highest:

| Records, checks | Before | With the design | Change |
|---|---|---|---|
| Reference, `null_ratio` | 334 (333 to 369) | 340 (340 to 343) | +1.8% |
| Reference, all | 636 (634 to 642) | 640 (637 to 644) | +0.6% |
| Reference, `null_ratio` and rule | 402 (401 to 416) | 409 (408 to 415) | +1.7% |
| Dense numeric, `null_ratio` | 1826 (1818 to 1834) | 1874 (1865 to 1893) | +2.6% |
| Dense numeric, all | 2116 (2112 to 2130) | 2167 (2160 to 2172) | +2.4% |
| Nested unread, `null_ratio` | 1828 (1823 to 1835) | 1844 (1837 to 1855) | +0.9% |
| Escaped strings, `null_ratio` | 1702 (1690 to 1736) | 1706 (1695 to 1739) | +0.2% |
| Non-ASCII, `null_ratio` | 319 (316 to 325) | 324 (322 to 324) | +1.6% |

The finished code, 2026-12-28, on an x86-64 server that did nothing else: `dqstream_bench core` as it
is, each figure the median of 3 starts in alternation. Every row was measured twice: with the usual
build, and with a build that puts functions and loops of both versions on the same boundaries.

| Records, checks | Before | After | Change | Before, aligned | After, aligned | **Change, aligned** |
|---|---|---|---|---|---|---|
| Reference, `null_ratio` | 576 | 604 | +4.9% | 566 | 567 | **+0.2%** |
| Reference, all | 1018 | 1052 | +3.3% | 1011 | 1008 | **-0.3%** |
| Reference, `null_ratio` and rule | 700 | 734 | +4.9% | 672 | 671 | **-0.1%** |
| Dense numeric, `null_ratio` | 3305 | 3590 | +8.6% | 3110 | 3150 | **+1.3%** |
| Dense numeric, all | 3788 | 4012 | +5.9% | 3573 | 3593 | **+0.6%** |
| Nested unread, `null_ratio` | 2554 | 2525 | -1.1% | 2514 | 2505 | **-0.4%** |
| Escaped strings, `null_ratio` | 2463 | 2467 | +0.2% | 2444 | 2424 | **-0.8%** |
| Non-ASCII, `null_ratio` | 567 | 584 | +3.0% | 556 | 557 | **+0.2%** |

**The usual build also measures where the linker put the functions.** A third program held the same
product code and a longer list of benchmark sets. The machine code of the functions that handle a
record was the same, instruction for instruction, only at other addresses. It took 574 ns for the
reference record and 3290 for the dense one: as fast as before the change. So the 8.6% come from the
addresses, and any other change can move them again. With equal boundaries, all 19 rows of the
benchmark are between -1.0% and +1.3%.

End to end, with `null_ratio` on every field, the same server gave what it gave before the change
(in parentheses the [figures of 2026-12-23](https://github.com/cetingokhan/dqstream/blob/a541ee0/docs/benchmarks.md)):
557,000 records per second (561,000) on a backlog with windows of 1,000, 576,000 (587,000) with windows
of 100,000, and at 100,000 records per second a median of 4 ms, 15 MiB and 0.26 of a core, all three as
before.

With both new checks added to the four of the benchmark, on every field:

| | Four checks | Six checks |
|---|---|---|
| One record, one thread | 1012 ns | 1196 ns |
| 100,000 records per second: median, 99th percentile | 4 ms, 8 ms | 5 ms, 8 ms |
| The same: peak memory, cores | 17 MiB, 0.34 | 17 MiB, 0.36 |
| Backlog, windows of 1,000 | 457,000 per second | 419,000 per second |
| Highest rate that all five runs sustained | 451,000 per second | 382,500 per second |

The search ended at 425,000 per second with six checks, but in one of five runs there the latency kept
growing and 1.5 s of records were waiting at the end; no result was lost. The figure is 90% of that.

The compiler has the same effect as the linker: code that is never called
made the shared path slower, as in an [earlier comparison](../decisions.md#checks-of-several-fields-in-the-path-of-a-record-inlined-vs-a-function-of-their-own).
Three observations from the prototype:

- A separate loop for watched objects made the reference record 7% and dense records 10% slower, in
  pipelines that did not use it. Keeping the watch inside the node, behind a function that is not
  inlined, avoids most of that.
- Choosing between two versions of the loop when compiling (a const generic) did not help. Dense
  records became 17% to 24% slower.
- **A new benchmark in `tools/bench` changes the result too.** With a second module that calls the
  processor in the same program, dense records took 1940 ns instead of 1874.

### Cost of the checks

1 KB records with 5, 20 or 100 keys in `$.payload`, windows of 1,000 records, and `null_ratio` on five
of the fields in every case. `value_type` is added to those five fields. `schema_drift` lists all keys
as required; "with names" keeps 20 unexpected names. ns per record, median of 4 runs; most runs were
within 2% of it, and all within 4%.

| Keys | Records | Without | `value_type` | `schema_drift` | with names |
|---|---|---|---|---|---|
| 5 | match the list | 337 | 396 | 375 | 374 |
| 5 | one key renamed | 330 | 390 | 371 | 375 |
| 5 | every key new, in every record | 322 | 377 | 362 | 432 |
| 5 | keys in random order | 372 | 428 | 433 | 431 |
| 5 | half of the keys, at random | 296 | 354 | 340 | 339 |
| 20 | match the list | 629 | 690 | 676 | 676 |
| 20 | one key renamed | 633 | 690 | 675 | 678 |
| 20 | every key new, in every record | 599 | 656 | 692 | 995 |
| 20 | keys in random order | 933 | 965 | 1115 | 1112 |
| 20 | half of the keys, at random | 466 | 524 | 533 | 532 |
| 100 | match the list | 2378 | 2437 | 2512 | 2510 |
| 100 | one key renamed | 2349 | 2407 | 2455 | 2458 |
| 100 | every key new, in every record | 2154 | 2209 | 2861 | 3425 |
| 100 | keys in random order | 3742 | 3740 | 4401 | 4407 |
| 100 | half of the keys, at random | 1721 | 1776 | 2173 | 2173 |

### Ways to look a key up

In the processor, in an earlier version of the prototype, with `schema_drift` on. ns per record,
median of 4 rounds in alternation; the time without the check was 656 to 680 for 20 keys and 2478
to 2602 for 100 keys in order.

| Keys | Records | Today's search | Hash table | Expected order, then today's search | **Expected order, then hash table** |
|---|---|---|---|---|---|
| 20 | match the list | 960 | 784 | 704 | **699** |
| 20 | every key new | 927 | 733 | 928 | **735** |
| 20 | random order | 1458 | 1110 | 1481 | **1157** |
| 100 | match the list | 4725 | 2986 | 2592 | **2597** |
| 100 | every key new | 4363 | 3068 | 4359 | **3070** |
| 100 | random order | 8748 | 4355 | 8654 | **4534** |

With 5 keys all four were within 18 ns of each other. In random order the two that expect an order were
the slower ones.

The search alone, outside the processor. ns per key, middle of three runs, for 5 / 20 / 100 listed
names:

| Way | Keys in order | Every key new | Random order |
|---|---|---|---|
| Scan | 4.3 / 8.8 / 31 | 3.5 / 9.9 / 41 | 7.6 / 17 / 41 |
| Bisection | 10 / 15 / 30 | 10 / 14 / 18 | 19 / 31 / 51 |
| Length and first 8 bytes, then the name | 5.9 / 8.5 / 29 | 4.7 / 9.4 / 35 | 9.7 / 18 / 36 |
| Hash table of the standard library | 9.8 / 10 / 10 | 8.1 / 9.9 / 16 | 12 / 15 / 16 |
| Hash table with a cheap hash | 4.3 / 4.5 / 4.9 | 3.1 / 3.6 / 6.6 | 5.7 / 6.8 / 7.7 |
| Perfect hash | 3.7 / 4.1 / none found | 4.0 / 4.0 / none found | 5.0 / 6.3 / none found |
| **Expected order, then the cheap hash** | 3.1 / 2.7 / 2.6 | 3.4 / 3.9 / 7.1 | 9.5 / 10 / 10 |
| Fingerprint of the whole key set | 2.0 / 3.9 / 5.2 | 5.1 / 7.7 / 11 | 7.3 / 11 / 13 |

### Memory and allocations

Counted with `stats_alloc`, with 5, 20 and 100 required names, for records that match, have one renamed
key, have only new keys, or have their keys in another order each time:

- **0 allocations for each record** in every case, with and without names.
- One record with 60,000 unexpected keys after 1,000 records with new keys left the memory of the
  open window where it was, to the byte.
- An open window with its lane took 3.4 KB with 5 names, 4.0 KB with 20 and 7.2 KB with 100, and 1.9 KB
  more when 20 unexpected names were kept. About 2.2 KB of it does not depend on the check.
- The estimate for the memory budget grew by exactly as much as the memory did, both with the number
  of listed names and with the kept ones.

### Correctness

These tests passed on the measured design:

- 20,000 random documents compared with a `serde_json` tree, with repeated and escaped keys, repeated
  objects, and objects that are absent or something else.
- 200 listed names in several orders.
- A listed field that no check reads, with a value that cannot be held (`1e999`) or that is not UTF-8:
  the record counts as malformed exactly when it does without the check.
- The existing tests of extraction and allocation, unchanged.

The `extraction` fuzz target compares the finished code with a document tree as well. It found one thing
that the tests had not: the keys of an object are read as text only if something looks into the object.
Comparing them does. So a record with a key that is not valid UTF-8, or that escapes half of a surrogate
pair, becomes malformed when `schema_drift` is the first check to look into that object, as it does with
a check on one of its fields. The first is not valid JSON, and the second cannot be held as text, so
this stays, and the documentation says it.

### To repeat this

The benchmark of the prototype is not in the repository. It builds the records described under
[cost of the checks](#cost-of-the-checks) and calls `Processor::record`. Pipelines without the checks
are measured with `dqstream_bench core`, which is. The commands, in the development container:

```sh
cargo build --release -p dqstream_bench
dqstream_bench core            # each version in turn, several times
dqstream_bench schema core     # only in the prototype: the cost of the checks
dqstream_bench schema lookup   # only in the prototype: the search alone
cargo test -p dqstream_processor
```

The sets with the new checks are now part of the benchmark (`value_type`, `schema_drift`, `all`). The
aligned build adds these flags:

```sh
RUSTFLAGS="-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5" \
  cargo build --release -p dqstream_bench
```

Give each version its own `CARGO_TARGET_DIR`. Cargo recognizes changed files by their time, and all
copies are mounted at the same path in the container. One such directory takes 1.8 GB.

## How other projects do it

Read for ideas; no code was taken.

| Project (license) | Approach |
|---|---|
| [simdjson](https://github.com/simdjson/simdjson/blob/75070390e5a8823046e8b1496a65772d5f49f13a/doc/basics.md) (Apache-2.0) | Fields are fastest when asked for in the order of the document. A perfect hash for fixed sets of keys, which its own documentation does not call faster in every case |
| [Jackson Afterburner](https://github.com/FasterXML/jackson-modules-base/blob/64483ed66a33eebd449c9c680d159f842f64903e/afterburner/src/main/java/tools/jackson/module/afterburner/deser/SuperSonicBeanDeserializer.java) (Apache-2.0) | Expects properties in a known order and falls back to a lookup when one differs |
| [arrow-json](https://github.com/apache/arrow-rs/blob/04c65786cda7f048e6c0fb58855417b236dc55a4/arrow-json/src/reader/struct_array.rs) (Apache-2.0) | A scan below 16 fields and a hash map from there. In strict mode an unknown field is an error |
| [Arroyo](https://github.com/ArroyoSystems/arroyo/blob/fbf15e9d698b5267b652d37257bc24e8361a7a9c/crates/arroyo-formats/src/de.rs) (Apache-2.0) | Uses arrow-json without strict mode, so unknown fields are ignored |
| [serde derive](https://github.com/serde-rs/serde/blob/8efca92505350244fc238dedb719d9d28b00bb21/serde_derive/src/de/identifier.rs) (MIT or Apache-2.0) | Fields are known when compiling. An unknown one is ignored, or an error with `deny_unknown_fields` |
| [sonic-rs](https://github.com/cloudwego/sonic-rs/blob/c143c0e7138ae0fe1d4e1ecb928d0d42c108880d/src/pointer/tree.rs) (Apache-2.0) | A tree of paths with a hash map in each node; stops once every path is found, so it never sees the other keys |
| [simd-json](https://github.com/simd-lite/simd-json/blob/00a71f6a931f7f365c23d7fc8d1f84ad693304d3/src/known_key.rs) (MIT or Apache-2.0) | Remembers the hash of known keys, on a document tree |
| [Vector](https://github.com/vectordotdev/vector/blob/a95afb8c281820c77e3fb974d17041442ac321dd/src/transforms/tag_cardinality_limit/config.rs) (MPL-2.0) | Limits how many different values of a tag it remembers: exact, by fingerprint or by a probabilistic filter |
| [Deequ](https://github.com/awslabs/deequ/blob/93dbba3394063ce0576aa4e546457c12cc58cee5/src/main/scala/com/amazon/deequ/analyzers/catalyst/StatefulDataType.scala) (Apache-2.0) | Five counters by type for a column. Schemas are [compared](https://github.com/awslabs/deequ/blob/93dbba3394063ce0576aa4e546457c12cc58cee5/src/main/scala/com/amazon/deequ/comparison/SchemaMatch.scala) for a whole table, not for each record |

What the designs take from them: counters by type, as in Deequ; the expected order with a fallback,
as in Afterburner; and a fixed number of exact names, as in Vector.

## `value_type`

A `Check` in the standard provider. Nothing changes in the core or the SDK.

```yaml ignore
targets:
  - field: amount
    extract: { mode: json_root, rule: $.payload.amount }
    checks:
      - kind: value_type
        config: { expected: [number], max_violation_ratio: 0.01 }
```

- **State:** a mask of one byte with the accepted types, and five `u64` counters.
- **Record:** the type gives a position; one counter goes up, and one bit says whether the record
  is a violation.
- **Window:** `observed` is the share of values of another type. `details` has the counter of
  each type.

| Value | Counts as |
|---|---|
| Missing, `null` | Not counted: never a violation, and not part of the share. How many are fine is the job of `null_ratio`; otherwise one absent field would fail two checks |
| `Bool` | `boolean` |
| `Integer` | `integer`, which `number` accepts too |
| `Number` without a fraction, such as `5.0` | `integer`, as [JSON Schema](https://json-schema.org/understanding-json-schema/reference/numeric) has it. This includes whole numbers too large for 64 bits |
| `Number` with a fraction | `number` |
| `Text` | `text` |
| `Composite` | `composite`: an object or a list |

**Decided:**

1. `5.0` is an integer, because JSON has one type of number and some producers write whole numbers
   that way.
2. A window without any typed value gives `error`, as with the other checks of the standard provider
   that cannot decide.

Telling an object from a list would need a new `Value` variant. That compiles everywhere,
since `Value` is `non_exhaustive`, but checks that look for `Composite` would quietly stop seeing one
of the two. Leave it until someone asks.

## `schema_drift`

### In the extractor

The extractor has a tree of nodes, one for each key on a configured path. The object to compare is a
node of that tree, and every listed name becomes a child of it. The node gets a **watch**:

- `present`: the object is there and is an object.
- One bit for each listed name, in as many 64-bit words as needed, so there is no limit of 64.
- The number of unexpected keys. If names are wanted, also where the first 32 of them are in the
  payload.
- For each child, the child that followed it last time.
- A hash table from name to child.

For each key of the object:

1. Take the child that followed the previous known key last time. If its name is equal, that is it.
2. Otherwise look in the hash table, and remember the answer for step 1.
3. If found and listed, set its bit. If not, count the key as unexpected.
4. Skip the value unless a check reads it.

The guide has [an example, record by
record](../../providers/standard/docs/index.md#how-it-guesses-the-next-field).

A key is accepted only after its whole name was compared. A wrong expectation, or two names with the
same hash, cost time and leave the result as it is.

| Case | What happens |
|---|---|
| The same key twice in an object | Sets the same bit twice. An unexpected one counts twice within the record, but the check counts records, so the result does not change |
| The object itself twice | The last one counts, as for values. The watch starts anew at each |
| Escaped keys (`"\u0061mount"`) | `serde_json` hands the key over unescaped, so they are compared as text. A kept name is copied to a buffer that is reused |
| Absent object, `null`, or another type | `present` is false. If names are required the record breaks the rule |
| Malformed record | Checks never see it. The keys stay in the watch until the whole record was read |
| A path that is configured but not listed | Unexpected, as any other key; its value is still read |
| Keys with a dot | Listed names are single keys, not paths, so a dot in them has no meaning |

Step 4 also keeps the check from changing which records are malformed. If the value of a listed
field were read, records with a number out of range or broken text in that field would become
malformed only because the check was switched on.

The check for the watch must sit in a function marked `#[inline(never)]`, which a node reaches only if
it has a watch or more than 8 children. All other nodes skip it.

**The hash** is a multiplication for every 8 bytes, written for this; no new dependency. Such a
hash is normally open to attack through chosen keys. Here only the configuration adds entries, so whoever
writes the records cannot make the table worse.

### In the SDK

```rust,ignore
pub trait RecordCheck: Send {
    /// The object whose keys the check compares, if it does.
    fn object(&self) -> Option<ObjectRequest<'_>> { None }
    // ...
}

pub struct ObjectRequest<'a> { pub path: &'a str, pub names: &'a [String], pub keep_names: bool }

pub struct ObjectKeys<'a> {
    pub present: bool,
    pub seen: &'a [u64],
    pub unexpected: u32,
    pub names: &'a [&'a str],
}
```

`RecordObservation` gets a field `object: Option<ObjectKeys>`. The processor asks each record check
once, when it is built.

- **Not breaking in practice.** `RecordObservation` is `non_exhaustive` and built with `new`, which
  keeps its parameters. A method with a default is what Cargo calls a
  [possibly breaking change](https://doc.rust-lang.org/cargo/reference/semver.html#trait-new-default-item):
  it matters only to a type that already calls a method `object` through another trait. Both new types
  should be `non_exhaustive` as well.
- **Would be breaking:** a method without a default, a new parameter of `RecordObservation::new`,
  or another meaning of `Composite`.
- **No trait of its own.** It would need its own registry, configuration and
  results, which a record check already has.
- **Not tied to JSON** ([#169](https://github.com/cetingokhan/dqstream/issues/169)). A check sees bits and
  names, not a parser. With Avro, `seen` and the unexpected fields follow from the writer's schema and
  can be worked out once for each schema. Protobuf has only numbers for unknown fields, so it
  can count them and not name them.

### In the check

- **Verdict:** a violation if a required bit is not set, or if there is an unexpected key.
- **Counters:** records without each required name, records without the object, and records with an
  unexpected key. The issue proposed to count every required field as missing when the object is
  absent. The check has one counter for such records instead, so a result has fewer figures.
- **Unexpected names** are kept only if `max_names` is above 0, because a key can be personal data.
  They are always counted.
- **Limits:** the first `max_names` names of a window, at most 100, of up to 100 bytes each. A longer
  one is not cut but left out, so that two names never look the same. Memory for them is reserved with
  the window. Records with any other name go to `unexpected_not_named`. Before a name is compared, a 64-bit tag of it is, which keeps records full of
  new keys affordable.
- **At most 32 names of one record** reach the check. If a record has more, it counts in
  `unexpected_not_named`, and the count of a kept name can then be too low.
- **`memory_bound`** covers the lists, the counters and the reserved names. A result can repeat every
  name, so the memory budget counts three times that bound for each result.

## Rejected

| Option | Why |
|---|---|
| A second parse, only for the keys | Would read each record twice, against one search for each key |
| Today's scan and bisection | With 100 keys, about 2,150 ns for each record instead of 120 |
| Hash table alone | 390 ns slower with 100 keys in order, which is the normal case. Only 180 ns faster in random order |
| Expected order with today's search behind it | As fast in order, but with 100 new or shuffled keys no better than today |
| Hash table of the standard library | Twice the time for each key. It protects against chosen entries, which cannot happen here |
| Perfect hash | At most 1 ns faster than the cheap hash. For 100 names, 10,000 tries found none in a table of four times the size |
| [`phf`](https://github.com/rust-phf/rust-phf/blob/f1e37ca59825814c4e4319d3d707747abb565b74/phf/src/lib.rs) | Its tables are made when compiling; the names come from the configuration |
| Length and first bytes before the name | Still a scan. Real names often start alike |
| Fingerprint of the key set | Has to hash every key, so it is slower than the expected order from 20 keys on. Two sets with the same fingerprint would give a wrong result unless the keys are compared as well |
| Raising `MAX_RECORD_FIELDS` and passing values | Would read values nobody needs, change which records are malformed, and still not show unexpected keys |
| One mechanism for both checks | `value_type` needs a value that every check already gets. Tied to `schema_drift` it would wait for the core change and pay for it |

## Risks

- **The cost for other pipelines depends on the compiler.** Small changes moved dense records by
  several percent, on the Apple processor and on the server. Compare aligned builds before looking for a
  cause in the code.
- **Producers that change the order of keys** in every record make the check slower, up to 660 ns with 100
  keys. The result stays right.
- **Two checks on one object** are refused when the pipeline starts.
- **Keys as data**, such as `{"user@example.com": 3}`: every record breaks the rule. This is correct, and
  the documentation advises against using the check on such an object.
- **Telling a plain name from an escaped one** is done by comparing its address with that of the
  payload, as the extractor does for text values. This is safe code.
