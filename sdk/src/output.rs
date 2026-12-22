// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Where results go.

use crate::{BoxFuture, CheckResult, Error};

/// Receives every result.
pub trait Output: Send {
    /// Files this writes to. The engine refuses to start two pipelines, or two parts of one,
    /// that would write the same file. It compares resolved paths: it does not see hard links, and on
    /// a file system that ignores case, not two spellings of a file that does not exist yet. Include files written on
    /// the way, such as a temporary one that is renamed over the target. None by default.
    fn writes(&self) -> Vec<std::path::PathBuf> {
        Vec::new()
    }

    /// Delivers the results. When it returns `Ok`, they are stored.
    ///
    /// # Arguments
    ///
    /// * `results` - stored together; `Ok` means all of them are.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if any result may not have been stored. The engine logs it, so it
    /// must not quote settings, such as an address that holds a secret, nor the content of a
    /// result. The call must be asynchronous: one that blocks its thread keeps the pipeline from
    /// stopping.
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>>;
}
