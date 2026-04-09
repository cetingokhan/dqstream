// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable streaming sink implementations.
//!
//! This crate houses all broker-specific [`Sink`](dqstream_common::Sink)
//! implementations for publishing check results. Each broker
//! lives in its own submodule, mirroring the `ingestion` crate.
//!
//! The sink typically publishes to the same broker type used
//! for ingestion, writing `CheckResult`s as JSON to the
//! configured output topic/stream/channel.
