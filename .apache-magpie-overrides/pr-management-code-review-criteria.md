# DQStream: code review criteria

## Repo-wide source files

| File | What it covers |
|---|---|
| `docs/standards.md` | Code, test, privacy, dependency and pull request rules |
| `docs/projectplan.en.md` | Scope and behavior contract |
| `AGENTS.md` | Instructions for agents |
| `SECURITY.md` | How a vulnerability is reported; never in a public issue or pull request |

## Per-area source files

| File | When it applies |
|---|---|
| `docs/design/providers.md` | The change touches `sdk/`, `core/`, `providers/` or `bin/` |
| `docs/benchmarks.md` | The change is performance-sensitive, see below |
| `docs/contracts.md` | The change touches the result message or the configuration format |
| `docs/glossary.md` | The change adds or renames a term |

## Performance and stability

Apply Override 2 and Override 3 of [pairing-multi-agent-review.md](pairing-multi-agent-review.md):
the checks of the three passes, and what is `blocking` although CI passes. A performance-sensitive
change is defined in `docs/standards.md`, section "Performance".

## Dependency licence policy

| Key | Value |
|---|---|
| `policy` | `custom` |
| `allowed` | `Apache-2.0`, `BSD`, `MIT`, `Unicode`, `Zlib` |
| `restricted` | `MPL` |
| `prohibited` | `GPL`, `AGPL` |
| `dev_dependencies` | `relaxed` |
| `reference` | `deny.toml` |
