// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of values of a field that have another type than expected.
//!
//! A missing or null value has no type. It is left out, so that one absent field does not fail
//! this check and `null_ratio` for the same reason.

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value};
use serde::Deserialize;

/// A type that a value can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueKind {
    /// `true` or `false`.
    Boolean,
    /// A whole number, also one written as `5.0`.
    Integer,
    /// Any number.
    Number,
    /// A string.
    Text,
    /// An object or a list.
    Composite,
}

/// What the types are called in `details`, in the order of [`ValueKind`].
const NAMES: [&str; 5] = ["boolean", "integer", "number", "text", "composite"];

/// Settings of a `kind: value_type` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValueTypeSettings {
    /// The types that are accepted, at least one.
    pub expected: Vec<ValueKind>,
    /// The largest share of values of another type that still passes, from 0 to 1.
    pub max_violation_ratio: f64,
}

/// Counts the values of a field by their type.
#[derive(Debug)]
pub struct ValueType {
    /// The accepted types, one bit for each [`ValueKind`].
    accepted: u8,
    /// Largest share of values of another type that passes.
    max: f64,
    /// Values of the current window, by [`ValueKind`].
    counts: [u64; NAMES.len()],
}

impl ValueType {
    /// Takes the accepted types and the threshold from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the accepted types and the largest ratio that passes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `expected` is empty or `max_violation_ratio` is not between
    /// 0 and 1.
    pub fn new(settings: &ValueTypeSettings) -> Result<Self, Error> {
        let max = settings.max_violation_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_violation_ratio must be between 0 and 1, not {max}"
            )));
        }
        if settings.expected.is_empty() {
            return Err(Error::Config("expected must name at least one type".into()));
        }
        let mut accepted = 0;
        for &kind in &settings.expected {
            accepted |= 1 << kind as u8;
            if kind == ValueKind::Number {
                accepted |= 1 << ValueKind::Integer as u8;
            }
        }
        Ok(Self {
            accepted,
            max,
            counts: [0; NAMES.len()],
        })
    }
}

impl Check for ValueType {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        let kind = match observation.value {
            Value::Missing | Value::Null => return RecordVerdict::Pass,
            Value::Bool(_) => ValueKind::Boolean,
            Value::Integer(_) => ValueKind::Integer,
            // JSON has one type of number, and some producers write 5 as 5.0.
            Value::Number(number) if number.fract() == 0.0 => ValueKind::Integer,
            Value::Number(_) => ValueKind::Number,
            Value::Text(_) => ValueKind::Text,
            _ => ValueKind::Composite,
        };
        self.counts[kind as usize] += 1;
        if self.accepted >> kind as u8 & 1 == 1 {
            RecordVerdict::Pass
        } else {
            RecordVerdict::Violation
        }
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        Some(size_of::<Self>())
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let counts = std::mem::take(&mut self.counts);
        let max = self.max;
        let typed: u64 = counts.iter().sum();
        let wrong: u64 = (0..)
            .zip(counts)
            .filter(|(kind, _)| self.accepted >> kind & 1 == 0)
            .map(|(_, count)| count)
            .sum();
        let observed = (typed > 0).then(|| wrong as f64 / typed as f64);
        let (status, severity, message) = match observed {
            None => (
                Status::Error,
                Severity::Critical,
                "no value in the window has a type to check".to_string(),
            ),
            Some(ratio) if ratio <= max => (
                Status::Passed,
                Severity::Info,
                format!("share of values of another type {ratio:.4} is within {max}"),
            ),
            Some(ratio) => (
                Status::Failed,
                Severity::Warning,
                format!("share of values of another type {ratio:.4} is above {max}"),
            ),
        };
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(max),
            message,
            details: NAMES
                .iter()
                .zip(counts)
                .map(|(name, count)| ((*name).to_string(), count.into()))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{Check, Observation, Outcome, RecordVerdict, Status, Value};

    use super::{ValueKind, ValueType, ValueTypeSettings};

    const EACH: [Value<'_>; 8] = [
        Value::Missing,
        Value::Null,
        Value::Bool(true),
        Value::Integer(5),
        Value::Number(5.0),
        Value::Number(5.5),
        Value::Text("5"),
        Value::Composite,
    ];

    fn check(expected: &[ValueKind], max_violation_ratio: f64) -> ValueType {
        ValueType::new(&ValueTypeSettings {
            expected: expected.to_vec(),
            max_violation_ratio,
        })
        .expect("valid settings")
    }

    /// The values that break the rule, by their position, and the verdict on the window.
    fn window(check: &mut ValueType, values: &[Value<'_>]) -> (Vec<u128>, Outcome) {
        let broken = (0..)
            .zip(values)
            .filter(|(position, value)| {
                check.observe(Observation::new(*position, **value)) == RecordVerdict::Violation
            })
            .map(|(position, _)| position)
            .collect();
        (broken, check.finish())
    }

    #[test]
    fn each_type_accepts_its_values_and_a_value_without_a_type_never_breaks_the_rule() {
        for (expected, broken) in [
            (&[ValueKind::Boolean][..], &[3, 4, 5, 6, 7][..]),
            (&[ValueKind::Integer], &[2, 5, 6, 7]),
            (&[ValueKind::Number], &[2, 6, 7]),
            (&[ValueKind::Text], &[2, 3, 4, 5, 7]),
            (&[ValueKind::Composite], &[2, 3, 4, 5, 6]),
            (&[ValueKind::Text, ValueKind::Number], &[2, 7]),
        ] {
            let (found, _) = window(&mut check(expected, 0.0), &EACH);
            assert_eq!(found, broken, "{expected:?}");
        }
    }

    #[test]
    fn passes_at_the_threshold_and_fails_above_it() {
        let mut check = check(&[ValueKind::Integer], 0.5);
        let (one, text) = (Value::Integer(1), Value::Text("1"));
        let (_, outcome) = window(&mut check, &[one, text, Value::Null, Value::Missing]);
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Passed, Some(0.5))
        );
        let (_, outcome) = window(&mut check, &[one, text, text]);
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Failed, Some(2.0 / 3.0))
        );
        // Nothing is left of the windows before.
        let (_, outcome) = window(&mut check, &[one]);
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Passed, Some(0.0))
        );
    }

    #[test]
    fn details_count_the_values_of_each_type() {
        let (_, outcome) = window(&mut check(&[ValueKind::Text], 1.0), &EACH);
        assert_eq!(
            serde_json::Value::Object(outcome.details),
            serde_json::json!({ "boolean": 1, "integer": 2, "number": 1, "text": 1, "composite": 1 })
        );
    }

    #[test]
    fn cannot_decide_without_a_value_that_has_a_type() {
        let mut check = check(&[ValueKind::Text], 1.0);
        for values in [&[][..], &[Value::Missing, Value::Null]] {
            let (_, outcome) = window(&mut check, values);
            assert_eq!((outcome.status, outcome.observed), (Status::Error, None));
        }
    }

    #[test]
    fn refuses_settings_it_cannot_use() {
        for max_violation_ratio in [-0.1, 1.1, f64::NAN] {
            let settings = ValueTypeSettings {
                expected: vec![ValueKind::Text],
                max_violation_ratio,
            };
            assert!(ValueType::new(&settings).is_err());
        }
        let settings = ValueTypeSettings {
            expected: vec![],
            max_violation_ratio: 0.0,
        };
        assert!(ValueType::new(&settings).is_err());
    }
}
