// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable streaming source implementations.
//!
//! This crate houses all broker-specific [`Source`](dqstream_common::Source)
//! implementations. Each broker lives in its own submodule:
//!
//! | Module | Broker | Status |
//! |--------|--------|--------|
//! | `kafka` | Apache Kafka / Redpanda | Planned |
//! | `redis` | Redis Streams | Planned |
//! | `iggy` | Apache Iggy | Planned |
//! | `flight`| Apache Arrow Flight | Planned |
//! | `pubsub`| GCP Pub/Sub | Planned |
//!
//! When the upstream data is already in Apache Arrow format,
//! the `flight` source uses Arrow Flight RPC to fetch batches
//! with zero serialization overhead.


pub mod kafka;

pub use kafka::{KafkaSource, KafkaSourceConfig};