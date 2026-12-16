// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::{Severity, Status};

/// The configured field of one record.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Value<'a> {
    /// The record has no such field.
    Missing,
    Null,
    Bool(bool),
    Number(f64),
    Text(&'a str),
    /// An object or a list.
    Composite,
}

/// What a check decided about one window.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub status: Status,
    pub severity: Severity,
    pub observed: Option<f64>,
    pub threshold: Option<f64>,
    pub message: String,
    /// Extra information of the check; not part of the result contract.
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// A data quality check. It keeps a bounded summary of a window, never the records.
pub trait Check: Send {
    /// Adds one value to the current window.
    fn observe(&mut self, value: Value<'_>);

    /// Returns the verdict for the window and starts the next one.
    fn finish(&mut self) -> Outcome;
}
