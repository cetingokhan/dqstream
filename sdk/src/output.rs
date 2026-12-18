// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Where results go.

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
