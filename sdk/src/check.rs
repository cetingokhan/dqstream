// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Checks: what they see of a record, and what they decide.

use crate::{Severity, Status};

/// The configured field of one record.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Value<'a> {
    /// The record has no such field.
    Missing,
    /// The field holds `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// A number.
    Number(f64),
    /// A string, borrowed from the record.
    Text(&'a str),
    /// An object or a list.
    Composite,
}

/// What a check decided about one window.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// Whether the window passed.
    pub status: Status,
    /// How much the verdict matters.
    pub severity: Severity,
    /// The measured value, if there is one.
    pub observed: Option<f64>,
    /// The limit it was compared with, if there is one.
    pub threshold: Option<f64>,
    /// One sentence for people.
    pub message: String,
    /// Extra information of the check; not part of the result contract.
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// A data quality check. It keeps a bounded summary of a window, never the records.
pub trait Check: Send {
    /// Adds one value to the current window.
    ///
    /// # Arguments
    ///
    /// * `value` - the configured field of one record.
    fn observe(&mut self, value: Value<'_>);

    /// Returns the verdict for the window and starts the next one.
    fn finish(&mut self) -> Outcome;
}
