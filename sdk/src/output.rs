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

    /// Names exactly where results go, in the words of
    /// [`Source::reads_from`](crate::Source::reads_from) of the same kind. `None`, the default, if it
    /// does not say.
    fn writes_to(&self) -> Option<String> {
        None
    }

    /// The most memory the output holds, in bytes, as far as its settings decide it, not
    /// counting the results it is given and one copy of them as they are written. `None`, the
    /// default, if it does not say. It is added up for the memory budget and enforces nothing.
    fn memory_bound(&self) -> Option<usize> {
        None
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
