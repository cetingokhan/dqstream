FROM rust:1.100.1-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake libssl-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Build only the publisher binary from the workspace.
COPY . .
RUN cargo build --release -p dqstream_kafka_publisher

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/dqstream_kafka_publisher /usr/local/bin/dqstream-kafka-publisher

ENTRYPOINT ["/usr/local/bin/dqstream-kafka-publisher"]
