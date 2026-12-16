// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::DqsError;
use serde::{Deserialize, Serialize};

/// Severity level of a check result.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CheckSeverity {
    Info,
    Warning,
    Critical,
}

/// Determines when a check runs relative to the message stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckMode {
    /// Runs immediately on each individual message.
    PerMessage,
    /// Runs once per completed window (count-based).
    Windowed,
}

/// The outcome of a single data quality check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    /// Name of the check that produced this result (e.g. `"psi"`, `"schema"`, `"null_ratio"`).
    pub check_name: String,
    /// Whether the check passed.
    pub passed: bool,
    /// Severity when the check fails.
    pub severity: CheckSeverity,
    /// Human-readable summary message.
    pub message: String,
    /// Arbitrary key-value details (scores, thresholds, field names, etc.).
    pub details: serde_json::Value,
}

/// Trait that every data quality check must implement.
/// Implementations choose execution mode with [`Check::mode`].
pub trait Check: Send + Sync {
    /// A unique, lowercase identifier for this check (e.g. `"psi"`, `"schema"`).
    fn name(&self) -> &str;

    /// Declares whether this check is per-message or windowed.
    fn mode(&self) -> CheckMode;

    /// Execute the check for one extracted field value.
    ///
    /// Override this for [`CheckMode::PerMessage`] checks.
    ///
    /// # Errors
    ///
    /// Returns [`DqsError::Check`] if the check cannot evaluate the value.
    fn run_single(&self, value: &serde_json::Value) -> Result<Vec<CheckResult>, DqsError> {
        let _ = value;
        Err(DqsError::Check(format!(
            "check '{}' does not support per-message execution",
            self.name()
        )))
    }

    /// Execute the check for a completed window of extracted values.
    ///
    /// Override this for [`CheckMode::Windowed`] checks.
    ///
    /// # Errors
    ///
    /// Returns [`DqsError::Check`] if the check cannot evaluate the window.
    fn run_window(&self, window: &serde_json::Value) -> Result<Vec<CheckResult>, DqsError> {
        let _ = window;
        Err(DqsError::Check(format!(
            "check '{}' does not support windowed execution",
            self.name()
        )))
    }
}
