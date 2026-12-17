# Development guide

## Quick start

You need **Docker** with Docker Compose, and Git. Everything else (Rust, CMake, Kafka) runs in
containers.

```bash
git clone https://github.com/cetingokhan/dqstream
cd dqstream
./dqdev all
```

The first run builds the development image and compiles `librdkafka`, so it takes several
minutes. Later runs reuse the cached layers and build output.

## Commands

| Command | What it does |
|---|---|
| `./dqdev all` | Every check, including integration tests. Run it before a pull request. |
| `./dqdev check` | Architecture, format, clippy, unit tests, API docs, licenses, advisories and website |
| `./dqdev test` | Unit tests; `./dqdev test -- NAME` runs the matching ones |
| `./dqdev it` | Integration tests against a throwaway Kafka |
| `./dqdev bench` | [Benchmarks](benchmarks.md) against a throwaway Kafka |
| `./dqdev arch`, `fmt`, `clippy`, `doc`, `deny` | One check; `arch` enforces the [extension model](standards.md#extension-model) |
| `./dqdev site` | Build the [website](https://cetingokhan.github.io/dqstream/) into `target/site` and check its links |
| `./dqdev format` | Rewrite files with rustfmt |
| `./dqdev hooks` | Once per clone: run the checks before every commit |
| `./dqdev shell` | A shell in the dev container, with Kafka running |
| `./dqdev down`, `clean` | Stop the environment; `clean` also deletes its caches |
| `./dqdev demo`, `demo-down` | Kafka, a test publisher and Kafka UI on http://localhost:8080 |

On Windows, run the commands inside WSL.

## How it fits together

| Piece | Role |
|---|---|
| `dqdev` | Shell script on the host: starts containers and calls `cargo xtask` |
| `dev/Dockerfile`, `dev/compose.yml` | The development image and its private Kafka (no published ports) |
| `tools/xtask` | The one definition of every check, used locally and in CI |
| `docker-compose.yml` | The demo stack, separate from the development environment |

To add a check to the pipeline, add a step in `tools/xtask/src/main.rs`.

## Working without the dev container

With Rust (the version in `rust-toolchain.toml` is installed by `rustup`), CMake and a C compiler:

```bash
cargo xtask arch fmt clippy test doc
```

Integration tests use the broker in `KAFKA_BOOTSTRAP_SERVERS`, by default `localhost:9092`,
which the demo stack provides:

```bash
./dqdev demo
cargo xtask it
```

`cargo xtask deny` needs `cargo install cargo-deny`, and `cargo xtask site` needs
`cargo install --locked mdbook@0.5.4`.

## Documentation

The pages are the Markdown files in `docs/`, and [SUMMARY.md](SUMMARY.md) is their navigation.
A provider documents itself in `providers/<name>/docs/index.md`, which the website picks up by
itself; [the standards](standards.md#documentation) say what it has to contain.
Link to other files with relative paths, as GitHub does: a link that leaves `docs/` is turned into
a GitHub link on the website. To look at the result:

```bash
./dqdev site
```

```bash
python3 -m http.server --bind 127.0.0.1 --directory target/site
```

## Writing an integration test

- Put it in the crate's `tests/` directory and mark it `#[ignore = "needs Kafka: run with ./dqdev it"]`.
- Read the broker from `KAFKA_BOOTSTRAP_SERVERS`.
- Use a new topic and consumer group per run, so tests do not see each other's data.
- Wait with a deadline, and print what was seen when it fails.

Examples: `providers/kafka/tests/kafka_source.rs` and `bin/dqstream/tests/engine.rs`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `the Docker daemon is not running` | Start Docker |
| Strange build errors after a toolchain update | `./dqdev clean`, then run again |
| Port 8080 or 9092 in use | Only the demo publishes ports; stop whatever holds them |
