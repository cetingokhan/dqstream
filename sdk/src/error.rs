// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The errors providers report.

use thiserror::Error;

/// Why a provider call failed. The kind decides what the engine may do next.
#[derive(Debug, Error)]
pub enum Error {
    /// The settings are wrong. DQStream refuses to start.
    #[error("Configuration error: {0}")]
    Config(String),

    /// The call may succeed if it is tried again.
    #[error("{0}")]
    Transient(String),

    /// Trying again cannot help.
    #[error("{0}")]
    Permanent(String),
}
