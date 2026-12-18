#!/bin/sh
# Builds a fuzz target with coverage instrumentation and runs it, on the toolchain of
# rust-toolchain.toml. Needs a C++ compiler, for libFuzzer.
#
#   fuzz/run.sh extraction -max_total_time=300
#
# Without a limit it runs until it finds something or is stopped. Inputs that reach new code are
# kept in fuzz/corpus, and an input that fails is written to fuzz/artifacts.
set -eu
cd "$(dirname "$0")"

usage="usage: fuzz/run.sh <extraction|configuration> [libFuzzer options]"
target="${1:?$usage}"
shift
host=$(rustc -vV | sed -n 's/^host: //p')

# The coverage that libFuzzer is guided by. Sanitizers would need a nightly toolchain.
# Naming the target keeps these flags away from build scripts and macros.
RUSTFLAGS="-Cpasses=sancov-module \
    -Cllvm-args=-sanitizer-coverage-level=4 \
    -Cllvm-args=-sanitizer-coverage-inline-8bit-counters \
    -Cllvm-args=-sanitizer-coverage-pc-table \
    -Cllvm-args=-sanitizer-coverage-trace-compares \
    -Cdebug-assertions" \
    cargo build --release --target "$host" --bin "$target"

mkdir -p "corpus/$target" "artifacts/$target"
exec "${CARGO_TARGET_DIR:-target}/$host/release/$target" \
    -artifact_prefix="artifacts/$target/" "$@" "corpus/$target" "seeds/$target"
