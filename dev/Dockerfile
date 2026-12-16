# Development and test image. Used by ./dqdev through dev/compose.yml.
# Keep the Rust version in step with rust-toolchain.toml.
FROM rust:1.100.1-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*

RUN rustup component add clippy rustfmt \
    && cargo install --locked cargo-deny@0.22.3

# Build output stays in a volume, so it never mixes with the host's `target/`.
ENV CARGO_TARGET_DIR=/target
WORKDIR /work
