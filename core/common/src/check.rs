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

/// The outcome of a single data quality check on one batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    /// Name of the check that produced this result (e.g. "psi", "schema", "null_ratio").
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
///
/// The pipeline collects all registered `Check` implementations and
/// runs them sequentially on each processed batch. Each check receives
/// the batch payload as a JSON value and returns zero or more
/// [`CheckResult`]s.
///
/// # Adding a new check
/// 1. Create a struct in `core/checks/src/`.
/// 2. Implement this trait.
/// 3. Register the struct in the server pipeline.
pub trait Check: Send + Sync {
    /// A unique, lowercase identifier for this check (e.g. `"psi"`, `"schema"`).
    fn name(&self) -> &str;

    /// Execute the check against a processed batch.
    ///
    /// `batch` is the Arrow-processed, JSON-serialized batch summary.
    /// Returns a list of results (may be empty if nothing to report).
    fn run(&self, batch: &serde_json::Value) -> Result<Vec<CheckResult>, DqsError>;
}
