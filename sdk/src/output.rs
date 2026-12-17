// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Where results and alerts go, and how the engine is observed.

use crate::{BoxFuture, CheckResult, Error};

/// Receives every result.
pub trait Output: Send {
    /// Delivers the results. When it returns `Ok`, they are stored.
    ///
    /// # Arguments
    ///
    /// * `results` - stored together; `Ok` means all of them are.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if any result may not have been stored.
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>>;
}

/// A check that has failed often enough to tell someone.
#[derive(Debug, Clone, PartialEq)]
pub struct Alert {
    /// The latest failing result.
    pub result: CheckResult,
    /// How many windows in a row have failed.
    pub consecutive_failures: u32,
}

/// Receives alerts only.
pub trait Notifier: Send {
    /// Sends one alert.
    ///
    /// # Arguments
    ///
    /// * `alert` - what to tell, and how often the check has failed.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the alert was not accepted.
    fn notify<'a>(&'a mut self, alert: &'a Alert) -> BoxFuture<'a, Result<(), Error>>;
}

/// Something that happened in the engine, for metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EngineEvent<'a> {
    /// A window ended and its checks were asked for their verdicts.
    WindowClosed {
        /// Name of the pipeline.
        pipeline: &'a str,
        /// Ordered part of the stream the window belongs to.
        lane: u32,
        /// How many records it held.
        records: u64,
    },
}

/// Observes the engine. Calls must return quickly and never block.
pub trait Telemetry: Send + Sync {
    /// Takes note of one event.
    ///
    /// # Arguments
    ///
    /// * `event` - what happened; its strings are borrowed for the call.
    fn record(&self, event: EngineEvent<'_>);
}
