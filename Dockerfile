# The release image of DQStream, and the files of the release archive.
#
#   docker build -t dqstream .                              the image
#   docker build --target package --output type=local,dest=out .   the archive's files
#
# The program is built on AlmaLinux 9, so that it runs with glibc 2.34 or newer: RHEL 9,
# Ubuntu 22.04, Debian 12 and later. OpenSSL, zlib and zstd are built into it.
# Keep the Rust version in step with rust-toolchain.toml.
#
# Every base image is pinned by digest, that of the multi-architecture index, so amd64 and arm64
# share it. The tag is for the reader: Docker uses only the digest, so change the two together.
# Dependabot updates the digests, see docs/releasing.md.

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS toolchain

FROM almalinux:9@sha256:02df05719ef287ebd0df0a1eedb9172a00bd70703aed7b25660e426b8e0d6047 AS build
RUN dnf install -y --setopt=install_weak_deps=False gcc gcc-c++ make cmake perl && dnf clean all
COPY --from=toolchain /usr/local/rustup /usr/local/rustup
COPY --from=toolchain /usr/local/cargo /usr/local/cargo
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH
# Lists the licenses of the dependencies, which a binary has to be distributed with. Its own
# dependencies stay out of the registry that the licenses of C libraries are taken from.
RUN CARGO_HOME=/tmp/tools cargo install --locked --root /usr/local cargo-about@0.9.3 --features cli \
    && rm -rf /tmp/tools

WORKDIR /src
COPY . .
RUN cargo build --release --locked --package dqstream \
    && mkdir /out \
    && cp target/release/dqstream /out/ \
    && sh deploy/licenses.sh /out/THIRD-PARTY-LICENSES.txt

FROM scratch AS package
COPY --from=build /out/dqstream /out/THIRD-PARTY-LICENSES.txt /
COPY LICENSE NOTICE deploy/package/ deploy/systemd/dqstream.service /
COPY pipelines.yaml /pipelines.yaml

FROM debian:trixie-slim@sha256:353279db7fe205451ab3aaf24621c31ce51c344b72fc8a1e9e8003dc03833747
LABEL org.opencontainers.image.title="DQStream" \
      org.opencontainers.image.source="https://github.com/cetingokhan/dqstream" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /var/lib/dqstream --create-home dqstream
COPY --from=build /out/dqstream /usr/local/bin/dqstream
COPY --from=build /out/THIRD-PARTY-LICENSES.txt /usr/share/doc/dqstream/
COPY LICENSE NOTICE /usr/share/doc/dqstream/

# Mount the pipeline file at /etc/dqstream/pipelines.yaml. Relative paths in it are relative
# to the working directory.
ENV DQSTREAM_PIPELINES_PATH=/etc/dqstream/pipelines.yaml \
    DQSTREAM_HEALTH_ADDRESS=0.0.0.0:9000
USER 10001
WORKDIR /var/lib/dqstream
EXPOSE 9000
ENTRYPOINT ["dqstream"]
