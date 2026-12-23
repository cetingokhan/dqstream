#!/bin/sh
# Builds the archive for macOS on the Mac it runs on, tries the program in it, and writes
# dist/dqstream-<version>-macos-<arch>.tar.gz. Needs Rust, CMake and the Xcode command line tools.
# The Linux archives come from the Dockerfile.
#
#   sh deploy/macos-package.sh <arch>       amd64 or arm64, which has to be that of this Mac
set -eu
arch="$1"
cd "$(dirname "$0")/.."

case "$(uname -s) $(uname -m) $arch" in
    "Darwin arm64 arm64" | "Darwin x86_64 amd64") ;;
    *)
        echo "error: this is $(uname -s) $(uname -m), which does not build for macOS $arch" >&2
        exit 1
        ;;
esac

version=$(sed -n '/^\[workspace.package\]/,/^\[workspace.dependencies\]/s/^version = "\(.*\)"/\1/p' Cargo.toml)
name="dqstream-$version-macos-$arch"
folder="target/macos-package/$name"
rm -rf target/macos-package
mkdir -p "$folder" dist

# The oldest macOS the program runs on, for Rust and for the C libraries alike. A target folder of
# its own: C libraries that were built for another version are not built again for this one.
export MACOSX_DEPLOYMENT_TARGET=13.0
export CARGO_TARGET_DIR="$PWD/target/macos-build"
cargo build --release --locked --package dqstream
cp "$CARGO_TARGET_DIR/release/dqstream" "$folder/"

# Its own dependencies stay out of the registry that the licenses of C libraries are taken from.
tools="$PWD/target/macos-tools"
if [ ! -x "$tools/bin/cargo-about" ]; then
    CARGO_HOME="$tools/home" cargo install --locked --root "$tools" cargo-about@0.9.3 --features cli
fi
PATH="$tools/bin:$PATH" sh deploy/licenses.sh "$PWD/$folder/THIRD-PARTY-LICENSES.txt"

cp LICENSE NOTICE pipelines.yaml deploy/macos/INSTALL.md "$folder/"

# Only libraries of the system may be needed at run time.
if otool -L "$folder/dqstream" | tail -n +2 | grep -v -E '^[[:space:]]+(/usr/lib/|/System/Library/)'; then
    echo "error: the program needs a library that a Mac may not have" >&2
    exit 1
fi
"$folder/dqstream" --version | grep -Fx "dqstream $version"
(cd "$folder" && ./dqstream check)

tar -C target/macos-package -czf "dist/$name.tar.gz" "$name"
echo "dist/$name.tar.gz"
