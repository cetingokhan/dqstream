// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable streaming source implementations.
//!
//! This crate houses all broker-specific [`Source`](dqstream_common::Source)
//! implementations. Each broker lives in its own submodule:
//!
//! | Module | Broker | Status |
//! |--------|--------|--------|
//! | `kafka` | Apache Kafka / Redpanda | Implemented |

pub mod kafka;

pub use kafka::{KafkaSource, KafkaSourceConfig};
