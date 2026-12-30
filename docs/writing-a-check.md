# Writing a check, or a provider

A check looks at one field, or at [several fields](#a-check-of-several-fields), over a window of records and says whether the data is as expected, and,
if it can, which records are not. You can write one without reading any ingestion or output code.

Read these two files next to this guide:

- [`null_ratio.rs`](../providers/standard/src/null_ratio.rs): the built-in reference check
- [`check_template.rs`](../providers/standard/tests/check_template.rs): a complete check with its
  provider and tests, to copy from

## The interface

```rust,ignore
pub trait Check: Send {
    /// Adds one record to the current window and says whether it breaks the rule.
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict;

    /// Returns the verdict for the window and starts the next one.
    fn finish(&mut self) -> Outcome;

    /// The most bytes the instance holds, if it says; `None` by default.
    fn memory_bound(&self, records: u64) -> Option<usize> { None }
}
```

The engine extracts the configured field from each record and calls `observe` with an
`Observation`: the `value` of the field and the `position` of the record within its partition.
When the window is complete it calls `finish`. Each partition has its own instance of your check.

| `Value` | The record has |
|---|---|
| `Missing` | no such field |
| `Null` | `null` |
| `Bool`, `Text` | a plain value; `Text` is lent for this call only |
| `Integer` | a whole number, exactly as written; JSON gives those that fit 64 bits |
| `Number` | any other number, as a double |
| `Composite` | an object or an array |

A check that only needs the amount asks for `value.as_f64()`, which takes both kinds of number and
rounds whole ones beyond 2^53. **Do not match on `Number` alone**: `5` is an `Integer`, and your
check would ignore it. One that tells values apart, such as ids, compares `Integer` itself.

Records that are not valid JSON never reach such a check; the engine counts them.

### Records that break the rule

`observe` answers for the record it was given:

| `RecordVerdict` | Meaning |
|---|---|
| `Violation` | This record breaks the rule, such as a missing value for `null_ratio` |
| `Pass` | It does not, or the check only judges the window as a whole |

The engine does the rest, the same for every check: it counts the violations, lists their
positions only up to a limit the user configured (none by default), adds the values only if the
user asked for them, and puts this into the result's [`violations`](contracts.md#violations). A check keeps none of it.
What one record says is separate from the verdict on the window: a window can pass and still have
violations.

A check can only report the record it is being given. One that learns later that an earlier record
was wrong cannot name it.

### A check of several fields

A check that needs more than one field of a record implements `RecordCheck` instead. It is the same
interface, except that `observe` gets a `RecordObservation`, whose `values` are the fields that the
pipeline file lists for the record. The user chooses their names, so the factory gets the names, in
the order of the values, next to the settings:

```rust,ignore
registry.add_record_check("ordered", |settings, fields| {
    Ok(Box::new(Ordered::new(&settings.parse()?, fields)?))
})?;
```

Look the names up once, when the check is built, and refuse a setting that names a field which is
not there. The built-in example is [`rule.rs`](../providers/standard/src/rule.rs), whose
conditions are written in the pipeline file; look there first whether it already does what you
need. A record has at most `MAX_RECORD_FIELDS` fields, 16. Records that could not be read
are given to `unreadable`, which ignores them unless you implement it. The engine counts and lists
violations as for other checks, without values. The [allocation test](#the-allocation-test) of such a check
uses `windows_do_not_allocate_per_record`.

### A check of the keys of an object

A `RecordCheck` can also ask which keys an object of the record has. It implements `object`, which
returns an `ObjectRequest`: the path of the object, the names to look for, and whether the names of the
other keys are wanted. `observe` then finds the answer in `observation.object`: whether the object
is there, one bit for each listed name, how many other keys it has, and the first 32 of their names. No
value is read for this. A key comes from the data, so put it into a result only if the user asks for
it, and keep a limited number. The built-in example is
[`schema_drift.rs`](../providers/standard/src/schema_drift.rs).

## A check, step by step

**1. Name it.** The `kind` is what users write in the pipeline file, in `snake_case`. Open an
[issue](https://github.com/cetingokhan/dqstream/issues) first, or take one that describes the check.

**2. Define its settings** as a struct with `#[serde(deny_unknown_fields)]`, so that a mistyped
key is refused instead of ignored.

**3. Validate them in the constructor** and return `Error::Config` with a message that says what
is allowed. The engine adds the field and check name, and does not start.

**4. Keep a summary, never the records.** Counters, a minimum, a fixed histogram. Anything that
grows with the number of distinct values needs a limit.

**5. `observe` runs for every record.** No allocation (a [test](#the-allocation-test) checks it), no
I/O, no logging of values. If the rule can be judged on one record, return
`RecordVerdict::Violation` for those that break it, and `Pass` otherwise.

**6. `finish` decides and resets.** Take your counters (`std::mem::take`), so the next window
starts empty.

| `status` | Use it when |
|---|---|
| `Passed` | the window is within the limit |
| `Failed` | it is not |
| `Error` | the check cannot decide, for example the window had no readable record |

`observed` is what you measured and `threshold` the limit. `message` is one sentence for people.
Put anything else in `details`, except the key `extraction`, which the engine fills. **Never put
field values in `message` or `details`**: results must not carry record data. Values reach a
result only through `violations`, and only when the user asks for them.

**7. Register it** in a provider. A built-in check goes into
[`providers/standard`](../providers/standard/src/lib.rs):

```rust,ignore
registry.add_check("empty_ratio", |settings| {
    Ok(Box::new(EmptyRatio::new(&settings.parse()?)?))
})?;
```

**8. Test it**: passing at the limit, failing above it, an empty window, a second window after the
first, refused settings and, if it judges records, which ones it reports. `Observation::new`
builds what the engine would give it. Then add the [allocation test](#the-allocation-test), which
shows that `observe` allocates nothing for each record.

```bash
./dqdev test -- empty_ratio
```

**9. Use it** in a pipeline file, and document the `kind` and its settings in the provider's
`docs/index.md`:

```yaml ignore
targets:
  - field: comment
    extract: { mode: json_root, rule: $.comment }
    checks:
      - kind: empty_ratio
        config: { max_empty_ratio: 0.2 }
```

## The allocation test

A test checks step 5. `check_does_not_allocate_per_record`, in the
[conformance kit](#the-conformance-kit), gives your check windows of 1,000 records and then of
4,000, and counts the allocations of each. The counts have to be equal: what a window costs, such
as the message that `finish` builds, is the same for both, and a record that costs an allocation
shows as the difference. The first window of each size is not counted, so that what a check keeps
between windows, such as the room of a set or the cache of a regular expression, does not make
the test fail. All of this is done five times, each time with a new check, and the smallest count of
each size is compared: other threads, such as that of the test harness, can only add to a count.

The test is a file of its own, `tests/allocation.rs`, with one test in it. The counters are those
of the whole process, and the tests of a file run in parallel, so a second test would add its
allocations to the count. The file installs the counting allocator, which needs
[`stats_alloc`](https://docs.rs/stats_alloc) among your dev-dependencies, next to the kit; the kit
does not re-export it. The static is a reference to one that `stats_alloc` provides, so that your
crate needs no `unsafe`.

```toml
[dev-dependencies]
dqstream_sdk = { workspace = true, features = ["conformance"] }
stats_alloc = { workspace = true }
```

Describe the check, and the field of the records of a healthy stream, in a fixture:

```rust,ignore
use std::alloc::System;

use dqstream_sdk::{
    Check, Error, Value,
    conformance::{CheckFixture, check_does_not_allocate_per_record},
};
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// The comment of each record, for the most records that the kit asks for: 4,000.
struct Comments(Vec<String>);

impl CheckFixture for Comments {
    /// A new check, as the engine builds one for each lane.
    fn check(&self) -> Result<Box<dyn Check>, Error> {
        let settings = EmptyRatioSettings { max_empty_ratio: 0.2 };
        Ok(Box::new(EmptyRatio::new(&settings)?))
    }

    /// The fields of the first `count` records, lent to the check.
    fn values(&self, count: usize) -> Vec<Value<'_>> {
        self.0[..count].iter().map(|text| Value::Text(text)).collect()
    }
}

// The only test of this file.
#[test]
fn observe_does_not_allocate_per_record() {
    // One comment in 20 is empty: that breaks the rule, and the window is still within its limit.
    let comments = (0..4_000)
        .map(|n| if n % 20 == 0 { String::new() } else { format!("comment {n}") })
        .collect();
    check_does_not_allocate_per_record(GLOBAL, &Comments(comments));
}
```

- **Give the values of a healthy stream.** Every window has to pass, and the kit fails if one does
  not: a check that is given no value it can use allocates nothing, which would prove nothing. Mix the
  kinds of value as real records do, with some missing or null, and for a check that remembers
  values, give values that are all different: that is the most it has to remember.
- **An exception is written down, with its reason.** If a check has to allocate for each record,
  override `CheckFixture::allocations_per_record` with the number you measured, and say why in its
  doc comment. The number is exact: the test also fails when the check gets better, so that the
  exception is lowered or removed and not forgotten.
- **When it fails**, the message gives both counts and what a record costs. Look in `observe` for
  `format!`, `to_string`, `clone`, `collect`, a `Vec`, a `HashSet` or a `Box` that is made for each
  record. Allocate in `finish`, or keep the buffer in the check and `clear` it.
- **The processor has one too**, in `core/processor/tests/allocation.rs`. It uses
  `windows_do_not_allocate_per_record`, which takes any code that handles the records of a window,
  and lists the kinds of record for which the JSON reader allocates, each with its measure and
  reason. Every built-in check has a test in `providers/standard/tests/allocation.rs`.

Run it with the other tests, alone with `./dqdev test -- allocation`, or with
`cargo test -p <crate> --test allocation`. It counts in a debug build, as CI does: an optimizer may
remove an allocation that nothing uses.

## The memory bound

Give `memory_bound`, so that the [memory budget](running.md#memory-budget) counts your check:
the most bytes one instance holds, itself included, while no window has more than `records`
records. A check with a fixed state returns `std::mem::size_of::<Self>()`, plus what it allocated
when it was built. One whose state grows with the values, up to a limit of its own, uses the
smaller of that limit and `records`. The budget warns about a check that does not say.

A source, an output and a notifier have a `memory_bound` of the same kind, documented in the SDK.

## A provider of your own

A provider is a crate that registers checks, sources or outputs. It is compiled into the binary;
DQStream never loads code at run time ([why](standards.md#extension-model)).

1. Create `providers/<name>` with `dqstream_sdk` as a dependency and, in its `Cargo.toml`:

   ```toml
   [lints]
   workspace = true
   ```

2. Implement `Provider`: `name`, and `register` with one `add_check`, `add_record_check`,
   `add_source`, `add_output` or `add_notifier` call per `kind`.
3. Add the crate to the workspace `members`, and to the binary in
   [`bin/dqstream/src/main.rs`](../bin/dqstream/src/main.rs):

   ```rust,ignore
   Engine::builder()
       .provider(&StandardProvider)
       .provider(&MyProvider)
       .run()
   ```

4. Document it in `providers/<name>/docs/index.md`, and add it to `PROVIDERS` in
   [`bin/dqstream/tests/documentation.rs`](../bin/dqstream/tests/documentation.rs).

`cargo xtask arch` checks the rules a provider has to follow, and `cargo test` its
documentation.

A provider outside this repository does the same in its own binary: see
[building your own DQStream](building.md).

### Sources and outputs

The smallest examples are the file [source](../providers/standard/src/file_source.rs) and
[output](../providers/standard/src/file_output.rs). Starting points for a broker, not finished and not
part of the build, are the sources for [Apache Iggy](../examples/provider-iggy) and
[Redis Streams](../examples/provider-redis).

- A **source** lends each payload to the engine. A record has a [`lane`](glossary.md) (an ordered part, such as a
  partition) and a `position` that only grows and can be read again. `commit` stores how far the
  results are published, for all the lanes of a round in one call. `poll` waits a while when there is nothing to read, and must not lose
  records if it is cancelled.
- A record is built with `Record::new`. A record without a payload, such as a Kafka deletion, has
  `None` there and not an empty slice. Headers are lent through the `Headers` trait, which the
  engine asks only if it needs one, so do not copy them.
- `RecordHandler::record` answers with a `Flow`. On `Flow::Stop` the record was **not taken**: keep
  it, end the poll without counting it, and hand it over first in the next poll, unless its lane
  is taken away until then. It is there for formats whose schema has to be fetched first; the engine does not use it yet.
- A source that has to stay in touch with its server implements `stand_by`, which runs while
  results cannot be published or the state cannot be saved.
- A source whose lanes can be taken away reports them with `RecordHandler::revoked`, or with the
  callback of `stand_by`, and its `commit` leaves out a lane that is lost and not reported
  yet.
- A source that several workers can read together accepts `share`. A lane must belong to one of
  them at a time, and each must get one if there are enough, as with a Kafka consumer group. The
  default refuses, which is right for a source that would read the whole stream each time. The
  engine does not use it yet ([#203](https://github.com/cetingokhan/dqstream/issues/203)).
- An **output** returns `Ok` from `publish` only when the results are stored.
- A source or output that writes files returns every one of them from `writes`, temporary files
  too, so that the engine can refuse two parts that write the same file. The default is none. An
  output that wraps another passes its files on.
- A source says what it reads with `reads_from` and an output where it writes with `writes_to`, in
  the same words, so that the engine can refuse a pipeline that would check its own results. An
  output that wraps another passes this on too.

Return `Error::Transient` for a failure that trying again may fix, and `Error::Permanent`
otherwise.

Settings can hold secrets. **Never quote one**, in an error or in a log. In the errors of building
a source or an output, the engine hides what a variable held only where it is quoted as it was
given: not if it was shortened, split or otherwise changed, not if it was written into the file
itself, and not in what a provider logs or returns once it is running.

### The conformance kit

Every source and output has to pass the kit in `dqstream_sdk::conformance`, and every check its
[allocation test](#the-allocation-test). The kit checks what the engine relies on:

| Part | The kit checks |
|---|---|
| Source | every record comes exactly once, with positions that only grow in a lane, and `poll` returns `Ok(0)` when there is nothing more |
| Source | without a `commit`, a source opened later hands over the same records again; after one, it continues after the committed position, losing nothing and repeating nothing older |
| Source | `commit` of an empty slice succeeds and does nothing, and the same positions can be committed twice |
| Source | a record that the handler does not take ends the `poll`, is not counted, and comes first and unchanged in the next one |
| Source | a lane that is taken away and not reported yet is left out of `commit`, and is reported by `stand_by` or the next `poll`; only for a source whose fixture can take a lane away (`take_away`) |
| Source | `share` refuses with `Error::Config`, or two sources that accepted it hand over every record between them, each lane by one of the two, and both get a lane if there are two |
| Output | `publish` returns `Ok` only when the results can be read back, and it takes an empty slice and the same results twice |
| Both | a source or output that cannot work reports the kind of error you say it must: `Error::Config`, `Error::Transient` or `Error::Permanent` |
| Check | windows of 1,000 and of 4,000 records make as many allocations, so that `observe` allocates nothing for each record |

The kit is behind the cargo feature `conformance`, so that it is not in a normal build. Switch it
on for your tests only:

```toml
[dev-dependencies]
dqstream_sdk = { workspace = true, features = ["conformance"] }
```

Describe your stream in a fixture and run the checks from a test. A source gets a fixture that
says how to open a new source on the stream, as a restart would, and what the stream holds. The
kit waits with deadlines, and needs no runtime of its own: the test drives its `async` functions.

```rust,ignore
use dqstream_sdk::{
    Error, Source,
    conformance::{SourceFixture, check_source},
};

struct Fixture { /* the stream: a topic, a file */ }

impl Fixture {
    /// A stream that nothing was committed to.
    fn new() -> Self { /* ... */ }
}

impl SourceFixture for Fixture {
    fn open(&self) -> Result<Box<dyn Source>, Error> {
        Ok(Box::new(MySource::new(/* the same stream, the same group */)?))
    }

    /// Each lane with the positions of its records.
    fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
        vec![(0, vec![0, 1, 2]), (1, vec![0, 1])]
    }
}

#[tokio::test]
async fn passes_the_conformance_kit() {
    // A new fixture for each check, because one check commits.
    check_source(Fixture::new).await;
}
```

A source whose lanes can be taken away also implements `take_away`: it makes the source opened
last lose a lane without having reported it yet. The default returns `false`, and then
`source_commits_nothing_of_a_lost_lane` checks nothing. The Kafka fixture is the example.

An output gets an `OutputFixture`, which opens a new output on an empty place and reads back what
was stored: `check_output` runs the checks. Both fixtures can offer `unusable()`: sources or
outputs that cannot work, each with the kind of error it has to report. Where you cannot make one
cheaply, leave it out, and say on the provider's documentation page which error cases your own
tests cover. Each check is also a function of its own, for example
`source_continues_after_a_commit`, to run one at a time. The file and Kafka providers are the
examples: see `providers/standard/src/conformance.rs` and `providers/kafka/src/conformance.rs`.

`connection_ref` is a reserved setting name: the engine reads it to add a
[named connection](running.md#named-connections) and takes it out, so a source or output never
receives a setting of that name.

## Before you open a pull request

- [ ] `./dqdev all` passes
- [ ] The behavior has tests, and a source or output passes the
  [conformance kit](#the-conformance-kit)
- [ ] A check has the [allocation test](#the-allocation-test), with its exceptions, if any,
  written down and explained
- [ ] The code has [doc comments](standards.md#doc-comments), with each parameter under
  `# Arguments`
- [ ] The `kind` has a section in the provider's `docs/index.md`, like those of the
  [standard provider](../providers/standard/docs/index.md), with an example and every setting
