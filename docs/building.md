# Building your own DQStream

The `dqstream` binary holds the official providers. To use a check, source, output or notifier of
your own, build a binary that holds it too: DQStream never loads code at run time
([why](standards.md#extension-model)). It is a small Rust project that you keep in your own
repository; you do not need to fork DQStream.

The complete example is [`examples/custom-build`](../examples/custom-build): a provider with one
check, `multiple_of`, its tests, and the binary. CI builds and tests it.

## What you need

- Rust, in the version of [rust-toolchain.toml](../rust-toolchain.toml) or later.
- For the standard provider also a C compiler, Perl and Make, which build OpenSSL for its
  [HTTP output](../providers/standard/docs/index.md#output-http).
- For the Kafka provider those, CMake and a C++ compiler, which build its client library.

## 1. The project

```bash
cargo new my-dqstream
```

Its `Cargo.toml`, with the version of DQStream you build on in place of `X.Y.Z`:

```toml
[package]
name = "my-dqstream"
version = "0.1.0"
edition = "2024"

[dependencies]
dqstream_sdk = "X.Y.Z"
dqstream_server = { git = "https://github.com/cetingokhan/dqstream", tag = "vX.Y.Z" }
dqstream_provider_standard = { git = "https://github.com/cetingokhan/dqstream", tag = "vX.Y.Z" }
dqstream_provider_kafka = { git = "https://github.com/cetingokhan/dqstream", tag = "vX.Y.Z" }
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# The engine brings the SDK of its tag. Without this, Cargo takes that one and the one of crates.io
# for two different crates.
[patch.crates-io]
dqstream_sdk = { git = "https://github.com/cetingokhan/dqstream", tag = "vX.Y.Z" }

[profile.release]
lto = true
codegen-units = 1
```

Only the SDK is on [crates.io](releasing.md#the-sdk). A provider in a crate of its own,
which you share between projects or publish, depends on `dqstream_sdk` alone and needs no patch;
the binary has it.

**Keep the versions the same everywhere.** If the binary gets two SDKs, the build fails and says that
your provider does not implement `Provider`, though it does: it implements that of the other SDK.

## 2. The provider

Write it as in [writing a check or a provider](writing-a-check.md), or copy
[`src/lib.rs`](../examples/custom-build/src/lib.rs) of the example. It registers what it offers:

```rust,ignore
impl Provider for ExampleProvider {
    fn name(&self) -> &'static str {
        "example"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_check("multiple_of", |settings| {
            Ok(Box::new(MultipleOf::new(&settings.parse()?)?))
        })
    }
}
```

## 3. The binary

`src/main.rs` lists the providers. Leave out one you do not need, and it is not in the binary:

```rust,ignore
fn main() -> ExitCode {
    Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        .provider(&ExampleProvider)
        .run()
}
```

It has the command line, configuration and signals of `dqstream`. Two providers that offer the same
`kind` are refused at start.

## 4. Test and run it

Test a check, source or output with the [conformance kit](writing-a-check.md#the-conformance-kit),
which is a feature of the SDK for your `[dev-dependencies]`. Then:

```bash
cargo build --release
```

```bash
DQSTREAM_PIPELINES_PATH=pipelines.yaml ./target/release/my-dqstream check
```

`check` reads the pipeline file and builds every component without starting one, so it shows
whether your kind is known and takes its settings. In this repository, the example runs with its
own file:

```bash
cd examples/custom-build && DQSTREAM_PIPELINES_PATH=pipelines.yaml cargo run
```

It writes one failed result to `results.ndjson`, because the third order has an amount of 1999. Stop
it with Ctrl+C.

## An image

```dockerfile
FROM rust:1-trixie AS build
RUN apt-get update && apt-get install -y cmake
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && useradd --system --uid 10001 --create-home dqstream
COPY --from=build /src/target/release/my-dqstream /usr/local/bin/dqstream
USER 10001
ENTRYPOINT ["dqstream"]
```

Commit `Cargo.lock`, which `--locked` needs. For an image you pass on, pin the base images by
digest and list the licenses of the dependencies, as the [Dockerfile](../Dockerfile) of DQStream does.
A tool that writes all of this from a list of providers is planned
([#44](https://github.com/cetingokhan/dqstream/issues/44),
[#163](https://github.com/cetingokhan/dqstream/issues/163)).

## Upgrading

Change the version everywhere it stands in `Cargo.toml`, read the [changelog](../CHANGELOG.md), and
run your tests. Before 1.0 a minor version may change the SDK; what counts as a change is in the
[version policy](releasing.md#the-sdk).
