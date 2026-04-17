// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use std::sync::Arc;

use dqstream_common::{Check, DqsError};

use crate::config::CheckEntry;

/// Build [`Check`] instances from pipeline YAML entries.
///
/// Current status: concrete check wiring is not implemented yet. Unknown or
/// unimplemented kinds are logged and skipped.
pub fn build_checks(entries: &[CheckEntry]) -> Result<Vec<Arc<dyn Check>>, DqsError> {
    #[allow(unused_mut)]
    let mut checks: Vec<Arc<dyn Check>> = Vec::with_capacity(entries.len());

    for entry in entries {
        match entry.kind.as_str() {
            // TODO: Wire concrete check implementations here.
            other => {
                tracing::warn!(kind = %other, "Skipping unimplemented check kind");
            }
        }
    }

    Ok(checks)
}
