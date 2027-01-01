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
| `./dqdev it` | Integration tests against a throwaway Kafka; the `commit_round_trips` measurement is left out |
| `./dqdev bench` | [Benchmarks](benchmarks.md) against a throwaway Kafka |
| `./dqdev compare` | The same scenarios with [other tools](comparison.md), in a privileged container; `./dqdev compare-down` removes it |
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

## The smoke benchmark in CI

After the integration tests, the `integration tests` job runs the `smoke` benchmark: one pipeline at
10,000 records per second for a minute. The job fails if a result is wrong or missing, or if
`dqstream` reaches more resident memory than the limit given with `--max-rss-mib` in
[ci.yml](../.github/workflows/ci.yml). Speed and latency never fail it: shared runners are too
noisy for them. The report is kept for five days as the `smoke-report` artifact of the run.

To see what CI sees, run the benchmark yourself. The log and the report (`peak_mib`) give the peak
memory; add `--max-rss-mib` with the number from `ci.yml` to fail the way CI does.

```bash
./dqdev bench -- scenario smoke --report target/smoke.json
```

A change that needs more memory raises the limit in `ci.yml` and says why in an entry in
[decisions](decisions.md) ([rules](standards.md#performance)).
How the current limit was chosen is in [decisions](decisions.md), and the design in
[benchmarking](design/benchmarking.md#the-smoke-gate-in-ci).

## Allocation tests

Tests check the rule that a record costs no allocation ([standards](standards.md#code)). Each one
runs the same number of windows of 1,000 and of 4,000 records and compares the total
allocations: what a window costs is the same for both, and what a record costs shows as the
difference. The kit is `dqstream_sdk::conformance`, see
[writing a check](writing-a-check.md#the-allocation-test); it counts with
[`stats_alloc`](https://docs.rs/stats_alloc), which only the kit and tests depend on.

| File | What it holds |
|---|---|
| `providers/standard/tests/allocation.rs` | Each built-in check allocates nothing for each record |
| `core/processor/tests/allocation.rs` | The processor, from the bytes of a record to the results of a window, does not either, except for the kinds of record the file lists, each with its measure and reason |
| `sdk/tests/allocation.rs` | The kit finds what it should, and no more |

- A file has one test only. The counters are those of the whole process, and the tests of a file
  run in parallel, so a second test would add its allocations to the count.
- The thread of the test harness still allocates a few times while the test starts. The kit
  measures each size five times and compares the smallest counts, which leaves that out.
- Run them all with `./dqdev test -- allocation`, or one with
  `cargo test -p dqstream_processor --test allocation`.
- A listed exception is exact: a change that makes the code allocate more fails the test, and so
  does one that makes it allocate less, until the number is lowered.

## Memory held

`bin/dqstream/tests/memory.rs` gives the built-in checks and the processor full windows, measures
the bytes they hold and compares them with what the [memory budget](running.md#memory-budget) is
worked out from. A change that makes a record, a window or a result cost more than counted fails
it: fix the code, or raise the bound where the code gives it and say why. It runs with the other
tests, so CI runs it; the [smoke benchmark](#the-smoke-benchmark-in-ci) limits the peak of the
whole process.

## Property tests and fuzzing

A property test says what has to hold for any input and tries it on random ones, with
[proptest](https://docs.rs/proptest). They run with the other tests:

| File | What it holds |
|---|---|
| `providers/standard/tests/windows.rs` | Windows of several lanes, with rewinds, revocations and idle time |
| `providers/standard/tests/ratios.rs` | The ratios and violation counts of the built-in checks |
| `core/server/src/moves.rs` | Lanes that move between the workers of a pipeline while its sink fails now and then: no result is lost or changed, and nothing is committed too early |
| `core/processor/tests/extraction.rs` | Field extraction finds what a document tree holds |
| `bin/dqstream/tests/configuration_properties.rs` | A damaged pipeline file is accepted or refused, without a panic |

A failing property prints the smallest input it found, and notes the case in a
`.proptest-regressions` file beside the test, which later runs try first; commit it with the fix.
To try more cases than usual, in `./dqdev shell` or with your own Rust:

```bash
PROPTEST_CASES=100000 cargo test --release -p dqstream_provider_standard --test windows
```

Fuzzing also tries random inputs, steered towards code that was not reached yet, for as long as
it is left running. The targets are in `fuzz/`, outside the workspace:

| Target | Input |
|---|---|
| `extraction` | The payload of a record |
| `configuration` | A pipeline file; sources, sinks and notifiers open nothing |

```bash
fuzz/run.sh extraction -max_total_time=300
```

The script works with the pinned toolchain and needs a C++ compiler, which the dev container has.
It runs without sanitizers, which need a nightly toolchain. Options after the target are those of
[libFuzzer](https://llvm.org/docs/LibFuzzer.html#options). The `configuration` target writes a
file for every input, which makes it many times slower on macOS than in the dev container.

What a target checks is in `fuzz/harness/`. The tests of the workspace compile and run the same
code on the seeds in `fuzz/seeds/`; the targets themselves are built only by the script. An input
that fails is written to `fuzz/artifacts/`. Copy it to `fuzz/seeds/<target>/` and the tests fail
on it too, and keep it fixed afterwards. There, the name of a pipeline file starts with `valid-`
if the engine has to accept it.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `the Docker daemon is not running` | Start Docker |
| Strange build errors after a toolchain update | `./dqdev clean`, then run again |
| Port 8080 or 9092 in use | Only the demo publishes ports; stop whatever holds them |
