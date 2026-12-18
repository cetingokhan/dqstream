# Writing a check, or a provider

A check looks at one field over a window of records and says whether the data is as expected, and,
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
}
```

The engine extracts the configured field from each record and calls `observe` with an
`Observation`: the `value` of the field and the `position` of the record within its partition.
When the window is complete it calls `finish`. Each partition has its own instance of your check.

| `Value` | The record has |
|---|---|
| `Missing` | no such field |
| `Null` | `null` |
| `Bool`, `Number`, `Text` | a plain value; `Text` is lent for this call only |
| `Composite` | an object or an array |

Records that are not valid JSON never reach a check; the engine counts them.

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

## A check, step by step

**1. Name it.** The `kind` is what users write in the pipeline file, in `snake_case`. Open an
[issue](https://github.com/cetingokhan/dqstream/issues) first, or take one that describes the check.

**2. Define its settings** as a struct with `#[serde(deny_unknown_fields)]`, so that a mistyped
key is refused instead of ignored.

**3. Validate them in the constructor** and return `Error::Config` with a message that says what
is allowed. The engine adds the field and check name, and does not start.

**4. Keep a summary, never the records.** Counters, a minimum, a fixed histogram. Anything that
grows with the number of distinct values needs a limit.

**5. `observe` runs for every record.** No allocation, no I/O, no logging of values. If the rule
can be judged on one record, return `RecordVerdict::Violation` for those that break it, and
`Pass` otherwise.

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
builds what the engine would give it.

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

## A provider of your own

A provider is a crate that registers checks, sources or outputs. It is compiled into the binary;
DQStream never loads code at run time ([why](standards.md#extension-model)).

1. Create `providers/<name>` with `dqstream_sdk` as a dependency and, in its `Cargo.toml`:

   ```toml
   [lints]
   workspace = true
   ```

2. Implement `Provider`: `name`, and `register` with one `add_check`, `add_source` or
   `add_output` call per `kind`.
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

A provider outside this repository does the same in its own binary.

### Sources and outputs

The smallest examples are the file [source](../providers/standard/src/file_source.rs) and
[output](../providers/standard/src/file_output.rs).

- A **source** lends each payload to the engine. A record has a [`lane`](glossary.md) (an ordered part, such as a
  partition) and a `position` that only grows and can be read again. `commit` stores how far the
  results are published, for all the lanes of a round in one call. `poll` waits a while when there is nothing to read, and must not lose
  records if it is cancelled.
- A source that has to stay in touch with its server implements `stand_by`, which runs while
  results cannot be published.
- A source whose lanes can be taken away reports them with `RecordHandler::revoked`, or with the
  callback of `stand_by`, and its `commit` leaves out a lane that is lost and not reported
  yet.
- An **output** returns `Ok` from `publish` only when the results are stored.

Return `Error::Transient` for a failure that trying again may fix, and `Error::Permanent`
otherwise.

Settings can hold secrets. **Never quote one**, in an error or in a log. In the errors of building
a source or an output, the engine hides what a variable held only where it is quoted as it was
given: not if it was shortened, split or otherwise changed, not if it was written into the file
itself, and not in what a provider logs or returns once it is running.

`connection_ref` is a reserved setting name: the engine reads it to add a
[named connection](running.md#named-connections) and takes it out, so a source or output never
receives a setting of that name.

## Before you open a pull request

- [ ] `./dqdev all` passes
- [ ] The behavior has tests
- [ ] The code has [doc comments](standards.md#doc-comments), with each parameter under
  `# Arguments`
- [ ] The `kind` has a section in the provider's `docs/index.md`, like those of the
  [standard provider](../providers/standard/docs/index.md), with an example and every setting
