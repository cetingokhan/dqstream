#!/bin/sh
# Writes the licenses of everything that is built into the dqstream binary to the file named
# as the argument: the Rust crates, then the C libraries their crates carry.
set -eu
out="$1"
cd "$(dirname "$0")/.."

cargo about generate --fail --manifest-path bin/dqstream/Cargo.toml -o "$out" deploy/about.hbs

registry="${CARGO_HOME:-$HOME/.cargo}/registry/src"
# A missing file is an error: the list would be incomplete.
append() {
    for file in "$registry"/*/$2; do
        printf '\n%s\n%s, from %s\n%s\n\n' \
            "--------------------------------------------------------------------------------" \
            "$1" "$(basename "$file")" \
            "--------------------------------------------------------------------------------" >>"$out"
        cat "$file" >>"$out"
    done
}
append librdkafka 'rdkafka-sys-*/librdkafka/LICENSES.txt'
append OpenSSL 'openssl-src-*/openssl/LICENSE.txt'
append zstd 'zstd-sys-*/zstd/LICENSE'
append zlib 'libz-sys-*/src/zlib/LICENSE'
