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
    /// A whole number, exactly as the record has it. Which numbers arrive like this depends on
    /// the record: `5` does and `5.0` does not, though they are equal. A check that only needs
    /// the amount takes both with [`Value::as_f64`].
    Integer(i128),
    /// Any other number: one with a fraction or an exponent, or too large to be read exactly.
    Number(f64),
    /// A string, borrowed from the record.
    Text(&'a str),
    /// An object or a list.
    Composite,
}

impl Value<'_> {
    /// The value as a double, if it is a number of either kind. A whole number beyond 2^53 is
    /// rounded, so compare [`Value::Integer`] itself where that matters, as for ids.
    #[must_use]
    #[inline]
    #[expect(
        clippy::cast_precision_loss,
        reason = "the documented rounding of large whole numbers"
    )]
    pub fn as_f64(self) -> Option<f64> {
        match self {
            // Nearly every whole number fits 64 bits, which the processor converts by itself.
            Self::Integer(value) => {
                Some(i64::try_from(value).map_or_else(|_| value as f64, |value| value as f64))
            }
            Self::Number(value) => Some(value),
            _ => None,
        }
    }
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

/// Most fields of a record that a [`RecordCheck`] can be given.
pub const MAX_RECORD_FIELDS: usize = 16;

/// What a [`RecordCheck`] is given of one record.
///
/// It is lent for one call of [`RecordCheck::observe`]. Outside this crate it is built with
/// [`RecordObservation::new`], so that it can gain fields without breaking a check.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct RecordObservation<'a> {
    /// Position of the record within its lane, as [`Record::position`](crate::Record) has it.
    pub position: u128,
    /// The configured fields of the record, in the order of the names that the check was made
    /// with, see [`Registry::add_record_check`](crate::Registry::add_record_check).
    pub values: &'a [Value<'a>],
    /// The keys of the object that the check asks for with [`RecordCheck::object`], if it does.
    pub object: Option<ObjectKeys<'a>>,
}

impl<'a> RecordObservation<'a> {
    /// What the engine hands to a check; for the tests of a check.
    ///
    /// # Arguments
    ///
    /// * `position` - position of the record within its lane.
    /// * `values` - the configured fields of the record, in the order of their names.
    #[must_use]
    pub fn new(position: u128, values: &'a [Value<'a>]) -> Self {
        Self {
            position,
            values,
            object: None,
        }
    }
}

/// The most names that an [`ObjectRequest`] can list.
pub const MAX_OBJECT_NAMES: usize = 1_000;

/// The object whose keys a [`RecordCheck`] compares with a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectRequest<'a> {
    /// Where the object is: `$` for the record itself, or a path such as `$.payload`.
    pub path: &'a str,
    /// The names to look for, each once. They are keys, so a dot in one has no meaning.
    pub names: &'a [String],
    /// Whether the check wants the names of the keys that are not in the list.
    pub keep_names: bool,
}

impl<'a> ObjectRequest<'a> {
    /// Asks for the keys of an object.
    ///
    /// # Arguments
    ///
    /// * `path` - `$` for the record itself, or a path such as `$.payload`.
    /// * `names` - the names to look for, at most [`MAX_OBJECT_NAMES`], each once.
    /// * `keep_names` - whether the check wants the names of the other keys.
    #[must_use]
    pub fn new(path: &'a str, names: &'a [String], keep_names: bool) -> Self {
        Self {
            path,
            names,
            keep_names,
        }
    }
}

/// Which keys one object of a record has, compared with the list of an [`ObjectRequest`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectKeys<'a> {
    /// Whether the record has the object. `false` also if something else is in its place, such as
    /// `null`.
    pub present: bool,
    /// One bit for each listed name, in the order of the list and from the lowest bit of the first
    /// word: whether the object has that key.
    pub seen: &'a [u64],
    /// How many keys are not in the list. A key that the object has twice counts twice.
    pub unexpected: u32,
    /// The first of those keys, if the check asked for them. If `unexpected` is larger than this
    /// slice is long, the others are not here: there were too many, or one was written with escapes
    /// and is very long.
    pub names: &'a [&'a str],
}

impl<'a> ObjectKeys<'a> {
    /// What the engine hands to a check; for the tests of a check.
    ///
    /// # Arguments
    ///
    /// * `present` - whether the record has the object.
    /// * `seen` - one bit for each listed name that the object has.
    /// * `unexpected` - how many keys are not in the list.
    /// * `names` - the first of them.
    #[must_use]
    pub fn new(present: bool, seen: &'a [u64], unexpected: u32, names: &'a [&'a str]) -> Self {
        Self {
            present,
            seen,
            unexpected,
            names,
        }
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

    /// The most memory the instance holds, in bytes, itself included, as long as no window has
    /// more than `records` records; `None`, the default, if the check does not say. It is added
    /// up for the memory budget and enforces nothing.
    ///
    /// # Arguments
    ///
    /// * `records` - most records of a window, at least 1.
    fn memory_bound(&self, records: u64) -> Option<usize> {
        let _ = records;
        None
    }
}

/// A data quality check that looks at several fields of a record together. Like a [`Check`], it
/// keeps a bounded summary of a window, never the records.
pub trait RecordCheck: Send {
    /// The object whose keys the check wants compared with a list; `None`, the default, if it only
    /// looks at the configured fields. The engine asks once, when the pipeline starts, and then
    /// fills [`RecordObservation::object`] for every record.
    fn object(&self) -> Option<ObjectRequest<'_>> {
        None
    }

    /// Adds one record to the current window and says whether it breaks the rule.
    ///
    /// The engine keeps what is reported, as for [`Check::observe`], without any value.
    ///
    /// # Arguments
    ///
    /// * `observation` - the position of one record and its configured fields.
    fn observe(&mut self, observation: RecordObservation<'_>) -> RecordVerdict;

    /// Adds a record that could not be read, for example because it is not valid JSON, and says
    /// whether that breaks the rule. By default it does not. [`RecordCheck::observe`] is not
    /// called for such a record.
    ///
    /// # Arguments
    ///
    /// * `position` - position of the record within its lane.
    fn unreadable(&mut self, position: u128) -> RecordVerdict {
        let _ = position;
        RecordVerdict::Pass
    }

    /// Returns the verdict for the window and starts the next one.
    fn finish(&mut self) -> Outcome;

    /// The most memory the instance holds, as [`Check::memory_bound`].
    ///
    /// # Arguments
    ///
    /// * `records` - most records of a window, at least 1.
    fn memory_bound(&self, records: u64) -> Option<usize> {
        let _ = records;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::Value;

    #[test]
    fn both_kinds_of_number_are_a_double_and_nothing_else_is() {
        for (value, expected) in [
            (Value::Integer(-3), Some(-3.0)),
            (Value::Number(2.5), Some(2.5)),
            // Rounded to the nearest double, whether or not it fits 64 bits.
            (
                Value::Integer(9_007_199_254_740_993),
                Some(9_007_199_254_740_992.0),
            ),
            (
                Value::Integer(i128::from(u64::MAX)),
                Some(18_446_744_073_709_551_616.0),
            ),
            (Value::Text("3"), None),
            (Value::Bool(true), None),
            (Value::Null, None),
        ] {
            assert_eq!(value.as_f64(), expected, "{value:?}");
        }
    }
}
