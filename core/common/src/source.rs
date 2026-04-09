// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::DqsError;

/// A raw message consumed from a broker source.
#[derive(Debug, Clone)]
pub struct RawMessage {
    /// Optional key (e.g. Kafka message key).
    pub key: Option<Vec<u8>>,
    /// Message payload bytes.
    pub payload: Vec<u8>,
    /// Broker-specific offset or identifier for acknowledgement.
    pub offset: Option<i64>,
}

/// Trait for consuming messages from a streaming source.
///
/// Each broker integration (Kafka, Redis Streams, Apache Iggy,
/// Redpanda, GCP Pub/Sub, Arrow Flight, etc.) implements this trait.
///
/// # Adding a new source
/// 1. Create a file in `core/ingestion/src/` (e.g., `redis.rs`).
/// 2. Define a struct and implement this trait.
/// 3. Register the source in the server pipeline via config `source.kind`.
pub trait Source: Send + Sync {
    /// A unique identifier for this source type (e.g. `"kafka"`, `"redis_stream"`).
    fn kind(&self) -> &str;

    /// Fetch the next batch of raw messages from the source.
    ///
    /// Returns up to `batch_size` messages. Returns an empty vec
    /// when no messages are available within the configured timeout.
    fn fetch_batch(
        &self,
        batch_size: usize,
    ) -> impl std::future::Future<Output = Result<Vec<RawMessage>, DqsError>> + Send;

    /// Commit/acknowledge the given offset back to the source.
    fn commit(
        &self,
        offset: i64,
    ) -> impl std::future::Future<Output = Result<(), DqsError>> + Send;
}
