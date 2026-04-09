// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use std::sync::Arc;

use dqstream_common::{Check, DqsError};

use crate::config::CheckEntry;

/// Build concrete [`Check`] instances from the pipeline YAML entries.
///
/// Each `CheckEntry` carries a `kind` string and an opaque `config` value.
/// This factory maps `kind` to the corresponding check struct, forwarding
/// the config for check-specific deserialization.
pub fn build_checks(entries: &[CheckEntry]) -> Result<Vec<Arc<dyn Check>>, DqsError> {
    #[allow(unused_mut)]
    let mut checks: Vec<Arc<dyn Check>> = Vec::with_capacity(entries.len());

    for entry in entries {
        match entry.kind.as_str() {
            // TODO: Wire concrete check implementations as they are built.
            //
            // Example:
            //   "psi" => {
            //       let cfg: PsiConfig = serde_yaml::from_value(entry.config.clone())
            //           .map_err(|e| DqsError::Config(format!("psi config: {e}")))?;
            //       checks.push(Arc::new(dqstream_checks::PsiCheck::new(cfg)));
            //   }
            other => {
                tracing::warn!(kind = %other, "Skipping unimplemented check kind");
            }
        }
    }

    Ok(checks)
}
