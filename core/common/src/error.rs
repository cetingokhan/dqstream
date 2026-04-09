// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum DqsError {
    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Ingestion error: {0}")]
    Ingestion(String),

    #[error("Processor error: {0}")]
    Processor(String),

    #[error("Check error: {0}")]
    Check(String),

    #[error("State error: {0}")]
    State(String),

    #[error("Output error: {0}")]
    Output(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Other(String),
}
