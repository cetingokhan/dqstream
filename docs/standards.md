# Project standards

The single place where DQStream's rules are written. People, CI and agent tools
(through [AGENTS.md](../AGENTS.md) and [Apache Magpie](../.apache-magpie-overrides/README.md))
all read this file. Change a rule here, and in the same pull request change whatever enforces it.

## Extension model

**Sources and checks are compiled in. DQStream never loads code at run time.** No shared
libraries, no WebAssembly plugins. To add a provider, build a binary that contains it. Outputs and
notifiers may instead run as separate containers that DQStream talks to over the network.

Why: every record passes through sources and checks. Compiled in, they borrow the record without
a copy, need no `unsafe` and have no version mismatch between binary and plugin. The alternatives
and measurements are in the [provider design](design/providers.md).

| What would break the rule | Refused by |
|---|---|
| Loading a library from our code (needs `unsafe`) | compiler (`unsafe_code = "forbid"`) |
| A crate that opts out of the workspace lints, or weakens `unsafe_code` | CI (`arch`) |
| A crate built as `cdylib`, `dylib` or `staticlib` | CI (`arch`) |
| A dependency that loads code at run time | CI (`deny`), list in [deny.toml](../deny.toml) |
| The SDK or a core crate depending on a provider | CI (`arch`) |
| A pipeline file that asks for a plugin, or has any unknown key | DQStream refuses to start |

These checks cover this repository and its binary. A fork can remove them, and they do not look
inside a third party's provider crate.

Changing this rule needs an issue and the agreement of the maintainers first.

## Code

| Rule | Enforced by |
|---|---|
| Formatted with `rustfmt` | CI (`fmt`) |
| No `clippy` warnings, including `pedantic` | CI (`clippy`) |
| No `unsafe` code | compiler (`unsafe_code = "forbid"`) |
| No `unwrap` in library or binary code; return an error with context | CI (`clippy::unwrap_used`) |
| Public functions returning `Result` document their errors | CI (`clippy`) |
| Errors are typed; a failure says which pipeline, topic or field | review |
| Borrow instead of copying; no allocation per message without a measured reason | review, and CI (`test`) where there is an [allocation test](development.md#allocation-tests): the processor and the built-in checks |
| No needless copies, allocations or hash lookups, and no large futures or stack frames | CI (`clippy`: `redundant_clone`, `needless_collect`, `format_push_string`, `set_contains_or_insert`, `iter_with_drain`, `rc_buffer`, `large_futures`, `large_stack_frames`) |
| Queues and buffers are bounded | review |
| The core stays free of broker and async dependencies | review |
| Anything specific to one external system lives in a provider; the core never depends on a provider ([design](design/providers.md)) | review |

## Tests

| Rule | Enforced by |
|---|---|
| Behavior changes come with tests | review |
| `cargo test` needs no external service | CI (`test`) |
| Tests that need Kafka are `#[ignore]`d with the reason, and run by `./dqdev it` | CI (`it`) |
| Tests wait for a condition with a deadline, never a fixed sleep | review |
| A check has an allocation test: nothing is allocated for each record, or the test lists the exception with its measure and reason | the test: CI (`test`); that a new check has one: review |
| Claims about speed or memory come with a benchmark | review |
| A built-in check and the processor hold no more memory than the [memory budget](running.md#memory-budget) counts | CI (`test`) |
| The `smoke` benchmark has right results, and `dqstream` stays under the memory limit set in [ci.yml](../.github/workflows/ci.yml) | CI (`bench`, in the integration job) |

## Documentation

| Rule | Enforced by |
|---|---|
| The website builds: landing page from `site/`, documentation from `docs/` and `providers/*/docs/` | CI (`site`) |
| A page to publish is listed in [SUMMARY.md](SUMMARY.md) | review |
| Links within the website, and links to files of this repository, resolve | CI (`site`) |
| Every provider has `providers/<name>/docs/index.md`, ending with its guarantees and limits | CI (`test`) |
| Every source, check and output a provider registers has a section there with a YAML example and each of its settings | CI (`test`) |
| YAML examples in the documentation are accepted by DQStream; `yaml ignore` marks one that cannot be | CI (`test`) |
| The result examples of the contract match the result type | CI (`test`) |
| Every module, type, field, function and method has a doc comment, private ones too | CI (`clippy`: `missing_docs`, `missing_docs_in_private_items`) |
| Public functions document when they return an error and when they panic | CI (`clippy`) |
| Every parameter of a function or method is described under `# Arguments`, and nothing else is | CI (`doc`) |
| Doc comments have no broken references, and their examples compile | CI (`doc`, `test`) |
| What the documentation says is what the code does | review |
| A word DQStream uses in its own sense is in [Terms](glossary.md), added by the change that introduces it | review |

### Doc comments

A doc comment (`///`, or `//!` at the top of a file for a module) is what a reader, and the API
documentation, see instead of the code.

- The first line is a sentence that says what the item does or is, not how. `Publishes the
  completed windows and only then commits their positions.`
- Do not repeat the name. Say what the name and the types cannot: units, limits, what `None`,
  zero or `false` means, and what the caller has to hold to.
- Every parameter except `self` has a line under `# Arguments`, written as
  ``* `name` - what it is``. Say what the type does not: units, range, what it is used for.
- A public function that returns a `Result` has an `# Errors` section, and one that can panic a
  `# Panics` section.
- A method that implements a trait inherits the trait's documentation, parameters included. Give
  it its own only if it adds something the caller needs.
- Tests are exempt. Their names say what they check.

```rust,ignore
/// Publishes the results, trying again after passing errors.
///
/// # Arguments
///
/// * `output` - where results go.
/// * `cancel_token` - cancel it to give up.
/// * `results` - published together.
///
/// # Errors
///
/// Returns [`Error::Permanent`] if trying again cannot help.
```

The check reads the source files, so it does not see functions that a macro writes; describe
their parameters all the same.

## Performance

A change is performance-sensitive when it touches what runs for each record or each window:
reading, field extraction, lanes, checks, windows, publishing or committing. It is measured even
if it claims nothing about speed or memory.

| Rule | Enforced by |
|---|---|
| A performance-sensitive change is measured before and after, on the same machine with nothing else heavy running, and the pull request gives the command and both results | review |
| The memory limit of the `smoke` benchmark is raised only with an entry in [decisions](decisions.md) that says why | review |

Extraction and checks are measured with `./dqdev bench -- core`, the engine and the providers with
`./dqdev bench -- scenario reference --runs 5`. CI does not check speed, so these measurements are
the only guard against a slower record path. The scenarios are in [benchmarks](benchmarks.md#run-them).

## Comparisons and decisions

When libraries, approaches or pieces of code are compared to choose one, by a benchmark or by a
quality test, the result is recorded in [comparisons and decisions](decisions.md), in the same
pull request as the change it leads to. Whoever makes the comparison adds the entry.

| Rule | Enforced by |
|---|---|
| Every comparison that decides a choice has an entry, newest first, following the template on that page | review |
| An entry names the date, the version and commit, the goal, the options, the metrics and the winner | review |
| The result is at most five sentences; the details stay in the pull request or a design page | review |
| If a benchmark was run, the entry names it (tool, command or scenario, machine) | review |
| A comparison whose loser is kept, or that changes nothing, is recorded too | review |
| The figures and the outcome of an entry stay as they are, and only its wording may be edited; a later comparison that overturns one adds a new entry linking it | review |

## Behavior

The [behavior contract](projectplan.en.md#5-behavior-contract) is binding. A change to the result
schema or to the configuration format needs an issue first.

## Privacy and security

| Rule | Enforced by |
|---|---|
| No message payloads in logs at `info` level or above | review |
| Credentials are never logged or committed | review |
| Vulnerabilities are reported privately, see [SECURITY.md](../SECURITY.md) | process |

## Dependencies

A new dependency needs a reason in the pull request. Licenses must be compatible with
Apache-2.0; CI (`deny`) checks them against the list in [deny.toml](../deny.toml) and fails on
security advisories, in every pull request and once a week.

## Commits and pull requests

- Checks run before every commit (`./dqdev hooks`, once per clone) and again in CI.
- A pull request is merged into `main` only when every CI job passes.
- Commit subjects follow [Conventional Commits](https://www.conventionalcommits.org/):
  `feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `perf:`, `ci:`, `chore:`.
- A pull request is one coherent change, with its documentation. It may close several related
  issues, at most 10.
- Link every issue it closes. Anything beyond a small fix needs an issue first.
- You are responsible for every line you submit, including code written with AI tools,
  and you must be able to explain it.

## Releases

| Rule | Enforced by |
|---|---|
| Only the Release workflow publishes, and only a maintainer starts it; merging publishes nothing | [release.yml](../.github/workflows/release.yml) |
| The workflow is a dry run unless `dry_run` is switched off, and a dry run writes nothing | Release workflow |
| A real run starts on `main`, and CI passed on that commit | Release workflow |
| A released version has a changelog entry and is the version in `Cargo.toml`; a prerelease (`X.Y.Z-rc.N`) has an entry of its own | Release workflow |
| What is published was built and tried by the same run | Release workflow |
| Base images are pinned by digest, and move only in a pull request that CI builds and tries ([releasing](releasing.md#base-images)) | review, [dependabot.yml](../.github/dependabot.yml), [package.yml](../.github/workflows/package.yml) |
| A published version is never replaced; a prerelease has no image tag but its own, and is marked as a pre-release | Release workflow |

The steps are in [releasing](releasing.md).

## Language

Code, comments, documentation, issues and pull requests are in English.
The project plan also has a Turkish copy.
