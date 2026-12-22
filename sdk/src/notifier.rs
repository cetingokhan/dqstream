// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Where alerts go.

use crate::{BoxFuture, CheckResult, Error};

/// Receives the results of the checks that alert, and nothing else.
///
/// A notifier is optional: the pipeline never waits for it. If it is slow, the alerts that do
/// not fit in its queue are dropped and logged; if it fails, the alerts of that call are lost.
pub trait Notifier: Send {
    /// The most memory the notifier holds, in bytes, as far as its settings decide it, not
    /// counting the alerts it is given and one copy of them as they are written. `None`, the
    /// default, if it does not say. It is added up for the memory budget and enforces nothing.
    fn memory_bound(&self) -> Option<usize> {
        None
    }

    /// Tells the world about the alerts.
    ///
    /// # Arguments
    ///
    /// * `alerts` - results whose `alert` says that the check is firing; never empty.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the alerts could not be sent. They are not tried again. The
    /// engine logs it, so it must not quote settings, such as an address that holds a secret,
    /// nor the content of a result.
    ///
    /// The call must be asynchronous: one that blocks its thread keeps the pipeline from
    /// stopping.
    fn notify<'a>(&'a mut self, alerts: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>>;
}
