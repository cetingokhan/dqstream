// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The records that break the rule of a check: all are counted, and as many of the first ones
//! as the configuration asks for are listed.
//!
//! A record that passes costs nothing here: nothing is allocated until a check reports one.

use dqstream_sdk::{
    Check, Error, ObjectRequest, Observation, Outcome, RecordCheck, RecordObservation,
    RecordVerdict, Value, Violation, Violations,
};
use serde::{Deserialize, Serialize};

/// Most records a result can be configured to list. With [`MAX_VALUE_BYTES`] it keeps a result
/// below the 1 MB that Kafka accepts for a message by default.
pub const MAX_VIOLATION_RECORDS: usize = 1000;

/// Longest string value a result carries, in bytes of UTF-8; a longer one is cut.
pub const MAX_VALUE_BYTES: usize = 128;

/// What the results of one check say about the records that break its rule.
///
/// By default they are only counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ViolationSettings {
    /// Most records a result lists, at most [`MAX_VIOLATION_RECORDS`]; further ones are only
    /// counted. 0, the default, lists none.
    pub max_records: usize,
    /// Whether each listed record carries the value of the field; without effect while
    /// `max_records` is 0. Off unless asked for, since results may be read by people who may
    /// not see the data.
    pub include_values: bool,
}

impl ViolationSettings {
    /// Refuses a limit that is too high.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `max_records` is above [`MAX_VIOLATION_RECORDS`].
    pub(crate) fn validate(self) -> Result<(), Error> {
        if self.max_records > MAX_VIOLATION_RECORDS {
            return Err(Error::Config(format!(
                "violations.max_records must be at most {MAX_VIOLATION_RECORDS}, not {}",
                self.max_records
            )));
        }
        Ok(())
    }
}

/// What a [`Judge`] needs of a check of either kind.
pub(crate) trait Judged {
    /// As [`Check::finish`].
    fn verdict(&mut self) -> Outcome;

    /// As [`Check::memory_bound`].
    ///
    /// # Arguments
    ///
    /// * `records` - most records of a window.
    fn holds(&self, records: u64) -> Option<usize>;

    /// The object whose keys the check asks for, see [`RecordCheck::object`].
    fn object(&self) -> Option<ObjectRequest<'_>> {
        None
    }
}

impl Judged for dyn Check {
    fn verdict(&mut self) -> Outcome {
        self.finish()
    }

    fn holds(&self, records: u64) -> Option<usize> {
        self.memory_bound(records)
    }
}

impl Judged for dyn RecordCheck {
    fn verdict(&mut self) -> Outcome {
        self.finish()
    }

    fn holds(&self, records: u64) -> Option<usize> {
        self.memory_bound(records)
    }

    fn object(&self) -> Option<ObjectRequest<'_>> {
        RecordCheck::object(self)
    }
}

/// One check of an open window, with the records that broke its rule so far.
pub(crate) struct Judge<C: ?Sized = dyn Check> {
    /// The check of the provider.
    check: Box<C>,
    /// How much of those records is kept.
    settings: ViolationSettings,
    /// Records that broke the rule.
    count: u64,
    /// The first of them, at most as many as the settings allow.
    listed: Vec<Violation>,
}

impl<C: Judged + ?Sized> Judge<C> {
    /// The object whose keys the check asks for, if it does.
    pub(crate) fn object(&self) -> Option<ObjectRequest<'_>> {
        self.check.object()
    }

    /// Starts with no record.
    ///
    /// # Arguments
    ///
    /// * `check` - a fresh instance.
    /// * `settings` - how much is kept of the records that break its rule.
    pub(crate) fn new(check: Box<C>, settings: ViolationSettings) -> Self {
        Self {
            check,
            settings,
            count: 0,
            listed: Vec::new(),
        }
    }

    /// Counts a record that broke the rule, and lists it while there is room. Kept out of line,
    /// so that a record that passes pays only for the branch.
    ///
    /// # Arguments
    ///
    /// * `observation` - the position of the record and its field.
    #[cold]
    #[inline(never)]
    fn note(&mut self, observation: Observation<'_>) {
        self.count += 1;
        if self.listed.len() < self.settings.max_records {
            self.listed
                .push(violation(observation, self.settings.include_values));
        }
    }

    /// The verdict on the window and the records that broke the rule; starts the next window.
    pub(crate) fn finish(&mut self) -> (Outcome, Option<Violations>) {
        let count = std::mem::take(&mut self.count);
        let records = std::mem::take(&mut self.listed);
        let violations = (count > 0).then_some(Violations { count, records });
        (self.check.verdict(), violations)
    }
}

impl Judge<dyn Check> {
    /// Hands one record to the check and notes it if it breaks the rule.
    ///
    /// # Arguments
    ///
    /// * `observation` - the position of the record and its field.
    pub(crate) fn observe(&mut self, observation: Observation<'_>) {
        if self.check.observe(observation) == RecordVerdict::Violation {
            self.note(observation);
        }
    }
}

impl Judge<dyn RecordCheck> {
    /// Hands one record to the check and notes it if it breaks the rule.
    ///
    /// # Arguments
    ///
    /// * `observation` - the position of the record and its fields.
    pub(crate) fn observe(&mut self, observation: RecordObservation<'_>) {
        if self.check.observe(observation) == RecordVerdict::Violation {
            self.note_record(observation.position);
        }
    }

    /// Tells the check about a record that could not be read, and notes it if that breaks the
    /// rule.
    ///
    /// # Arguments
    ///
    /// * `position` - the position of the record.
    pub(crate) fn unreadable(&mut self, position: u128) {
        if self.check.unreadable(position) == RecordVerdict::Violation {
            self.note_record(position);
        }
    }

    /// Notes a record that broke the rule, without a value: no single one did.
    ///
    /// # Arguments
    ///
    /// * `position` - the position of the record.
    fn note_record(&mut self, position: u128) {
        self.note(Observation::new(position, Value::Missing));
    }
}

/// What a result says about one record.
///
/// # Arguments
///
/// * `observation` - the record.
/// * `include_value` - whether its value may be kept.
fn violation(observation: Observation<'_>, include_value: bool) -> Violation {
    let mut truncated = false;
    let value = match observation.value {
        _ if !include_value => None,
        Value::Null => Some(serde_json::Value::Null),
        Value::Bool(value) => Some(value.into()),
        Value::Integer(value) => whole(value),
        Value::Number(value) => number(value),
        Value::Text(text) => {
            // The last place at or before the limit that does not split a character.
            let end = (0..=text.len().min(MAX_VALUE_BYTES))
                .rev()
                .find(|&end| text.is_char_boundary(end))
                .unwrap_or_default();
            truncated = end < text.len();
            Some(text[..end].into())
        }
        // A missing field has no value, and objects and lists are not kept by the extractor.
        _ => None,
    };
    Violation {
        position: observation.position,
        value,
        truncated,
    }
}

/// A whole number as JSON: exact if it fits 64 bits, signed or not, else the nearest double.
///
/// # Arguments
///
/// * `value` - the number as the record has it.
fn whole(value: i128) -> Option<serde_json::Value> {
    serde_json::Number::from_i128(value)
        .map(Into::into)
        .or_else(|| number(Value::Integer(value).as_f64()?))
}

/// A number as JSON, without a fraction if it is a whole one that a double holds exactly.
///
/// # Arguments
///
/// * `value` - the number as the check saw it.
#[expect(
    clippy::cast_possible_truncation,
    reason = "only whole numbers below 2^53 are converted"
)]
fn number(value: f64) -> Option<serde_json::Value> {
    /// The largest whole number up to which a double holds every one exactly, 2^53.
    const EXACT: f64 = 9_007_199_254_740_992.0;
    if value.fract() == 0.0 && value.abs() < EXACT {
        Some((value as i64).into())
    } else {
        serde_json::Number::from_f64(value).map(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{Observation, Value, Violation};
    use serde_json::json;

    use super::{MAX_VALUE_BYTES, MAX_VIOLATION_RECORDS, violation};

    fn kept(value: Value<'_>) -> (Option<serde_json::Value>, bool) {
        let Violation {
            value, truncated, ..
        } = violation(Observation::new(1, value), true);
        (value, truncated)
    }

    #[test]
    fn keeps_no_value_unless_asked_to() {
        for value in [Value::Null, Value::Number(1.0), Value::Text("secret")] {
            let listed = violation(Observation::new(4, value), false);
            assert_eq!(
                (listed.position, listed.value, listed.truncated),
                (4, None, false)
            );
        }
    }

    #[test]
    fn keeps_plain_values_as_they_are() {
        for (value, expected) in [
            (Value::Missing, None),
            (Value::Composite, None),
            (Value::Null, Some(json!(null))),
            (Value::Bool(true), Some(json!(true))),
            (Value::Number(-3.0), Some(json!(-3))),
            (Value::Integer(-3), Some(json!(-3))),
            (
                Value::Integer(9_007_199_254_740_993),
                Some(json!(9_007_199_254_740_993_i64)),
            ),
            (Value::Integer(u64::MAX.into()), Some(json!(u64::MAX))),
            (Value::Integer(1 << 80), Some(json!(2.0_f64.powi(80)))),
            (Value::Number(2.5), Some(json!(2.5))),
            (Value::Number(1e300), Some(json!(1e300))),
            (Value::Text("a"), Some(json!("a"))),
        ] {
            assert_eq!(kept(value), (expected, false), "{value:?}");
        }
    }

    #[test]
    fn cuts_a_long_string_between_characters() {
        let fits = "x".repeat(MAX_VALUE_BYTES);
        assert_eq!(kept(Value::Text(&fits)), (Some(json!(fits)), false));

        // The two byte character would end one byte beyond the limit.
        let long = format!("{}é", "x".repeat(MAX_VALUE_BYTES - 1));
        assert_eq!(
            kept(Value::Text(&long)),
            (Some(json!("x".repeat(MAX_VALUE_BYTES - 1))), true)
        );
    }

    #[test]
    fn the_largest_list_fits_a_kafka_message() {
        // A control character takes six bytes in JSON, the most any byte of a string takes.
        let text = "\u{1}".repeat(MAX_VALUE_BYTES);
        let mut listed = violation(
            Observation::new(u128::from(u64::MAX), Value::Text(&text)),
            true,
        );
        listed.truncated = true;
        let records = vec![listed; MAX_VIOLATION_RECORDS];
        let size = serde_json::to_vec(&records).expect("serializable").len();
        // Leaves 100 kB for the rest of the result.
        assert!(size < 900_000, "{size}");
    }
}
