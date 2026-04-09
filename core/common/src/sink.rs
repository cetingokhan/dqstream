// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::DqsError;
use crate::check::CheckResult;

/// Trait for publishing check results to a streaming sink.
///
/// Each broker integration (Kafka producer, Redis Streams,
/// Apache Iggy, Arrow Flight, etc.) implements this trait.
///
/// # Adding a new sink
/// 1. Create a file in `core/output/src/` (e.g., `redis.rs`).
/// 2. Define a struct and implement this trait.
/// 3. Register the sink in the server pipeline via config `sink.kind`.
pub trait Sink: Send + Sync {
    /// A unique identifier for this sink type (e.g. `"kafka"`, `"redis_stream"`).
    fn kind(&self) -> &str;

    /// Publish a batch of check results to the output destination.
    fn publish(
        &self,
        results: &[CheckResult],
    ) -> impl std::future::Future<Output = Result<(), DqsError>> + Send;
}
