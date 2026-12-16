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
    /// Source topic name for observability.
    pub topic: Option<String>,
    /// Partition index (broker-specific, e.g. Kafka partition).
    pub partition: Option<i32>,
}

/// Trait for consuming messages from a streaming source.
///
/// Implementations return one message per [`Source::fetch_one`] call.
/// Buffering and windowed execution are handled by the pipeline runner.
pub trait Source: Send + Sync {
    /// A unique identifier for this source type (e.g. `"kafka"`, `"redis_stream"`).
    fn kind(&self) -> &'static str;

    /// Fetch the next single message from the source.
    ///
    /// Returns `Ok(Some(_))` for a message, `Ok(None)` for idle polling,
    /// and `Err(_)` for unrecoverable failures.
    fn fetch_one(
        &self,
    ) -> impl std::future::Future<Output = Result<Option<RawMessage>, DqsError>> + Send;
}
