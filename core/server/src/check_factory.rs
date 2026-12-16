// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Turns the `checks` entries of a pipeline into check instances.

use std::sync::Arc;

use dqstream_common::{Check, DqsError};

use crate::config::CheckEntry;

/// Builds [`Check`] instances from pipeline YAML entries.
///
/// No check is implemented yet, so every entry is logged and skipped.
///
/// # Errors
///
/// Will return [`DqsError::Config`] once checks validate their settings.
pub fn build_checks(entries: &[CheckEntry]) -> Result<Vec<Arc<dyn Check>>, DqsError> {
    for entry in entries {
        tracing::warn!(kind = %entry.kind, "Skipping unimplemented check kind");
    }

    Ok(Vec::new())
}
