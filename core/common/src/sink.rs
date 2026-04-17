// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::DqsError;
use crate::check::CheckResult;

/// Trait for publishing check results to a streaming sink.
///
/// Each broker-specific output backend implements this trait.
pub trait Sink: Send + Sync {
    /// A unique identifier for this sink type (e.g. `"kafka"`, `"redis_stream"`).
    fn kind(&self) -> &str;

    /// Publish a batch of check results to the output destination.
    fn publish(
        &self,
        results: &[CheckResult],
    ) -> impl std::future::Future<Output = Result<(), DqsError>> + Send;
}
