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
| `docs/contracts.md` | The change touches the result message or the configuration format |
| `docs/glossary.md` | The change adds or renames a term |

## Dependency licence policy

| Key | Value |
|---|---|
| `policy` | `custom` |
| `allowed` | `Apache-2.0`, `BSD`, `MIT`, `Unicode`, `Zlib` |
| `restricted` | `MPL` |
| `prohibited` | `GPL`, `AGPL` |
| `dev_dependencies` | `relaxed` |
| `reference` | `deny.toml` |
