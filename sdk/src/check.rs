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

/// What a check is given of one record.
///
/// It is lent for one call of [`Check::observe`]. Outside this crate it is built with
/// [`Observation::new`], so that it can gain fields without breaking a check.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct Observation<'a> {
    /// Position of the record within its lane, as [`Record::position`](crate::Record) has it.
    pub position: u128,
    /// The configured field of the record.
    pub value: Value<'a>,
}

impl<'a> Observation<'a> {
    /// What the engine hands to a check; for the tests of a check.
    ///
    /// # Arguments
    ///
    /// * `position` - position of the record within its lane.
    /// * `value` - the configured field of the record.
    #[must_use]
    pub fn new(position: u128, value: Value<'a>) -> Self {
        Self { position, value }
    }
}

/// Whether one record keeps the rule of a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordVerdict {
    /// Nothing to report. Also the answer of a check that judges no single record.
    Pass,
    /// The record breaks the rule. The result of the window counts it, and names it by its
    /// position if the user asks for that and the configured limit is not reached.
    Violation,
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
    /// Adds one record to the current window and says whether it breaks the rule.
    ///
    /// The engine keeps what is reported: how many records and, if the user asks for them,
    /// their positions and values. A check does not keep them itself.
    ///
    /// # Arguments
    ///
    /// * `observation` - the position of one record and its configured field.
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict;

    /// Returns the verdict for the window and starts the next one.
    fn finish(&mut self) -> Outcome;
}
