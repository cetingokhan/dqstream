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
| Borrow instead of copying; no allocation per message without a measured reason | review |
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
| Claims about speed or memory come with a benchmark | review |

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
| Every public item is documented | CI (`clippy`, `missing_docs`) |
| Doc comments have no broken references, and their examples compile | CI (`doc`, `test`) |
| What the documentation says is what the code does | review |
| A word DQStream uses in its own sense is in [Terms](glossary.md), added by the change that introduces it | review |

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
security advisories.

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

## Language

Code, comments, documentation, issues and pull requests are in English.
The project plan also has a Turkish copy.
