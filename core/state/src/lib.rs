// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! RocksDB state management module.
//!
//! Responsible for reading and updating summary statistics
//! (reference population distributions) persistently without
//! holding raw data in memory.


use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PipelineState {
    /// Pipeline name — stored here for debugging convenience.
    pub pipeline_name: String,
    /// Total number of messages successfully consumed since first run.
    pub messages_processed: u64,
    /// Number of completed windows (each of `window_size` messages).
    pub windows_completed: u64,
    /// Messages accumulated in the current (incomplete) window.
    /// Reset to 0 after every completed window.
    pub current_window_progress: u64,
}