// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of records in which a field is missing or null.
//!
//! This is the reference check: a few counters, a verdict in `finish`, and no record kept. A
//! record whose field is missing or null breaks its rule, and is reported as such.

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value};
use serde::Deserialize;

/// Settings of a `kind: null_ratio` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NullRatioSettings {
    /// The largest share that still passes, from 0 to 1.
    pub max_null_ratio: f64,
}

/// Counts how often a field is missing or null.
#[derive(Debug)]
pub struct NullRatio {
    /// Largest share of missing or null values that passes.
    max: f64,
    /// Values of the current window.
    seen: u64,
    /// How many of them were missing or null.
    nulls: u64,
}

impl NullRatio {
    /// Takes the threshold from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the largest ratio that passes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `max_null_ratio` is not between 0 and 1.
    pub fn new(settings: &NullRatioSettings) -> Result<Self, Error> {
        let max = settings.max_null_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_null_ratio must be between 0 and 1, not {max}"
            )));
        }
        Ok(Self {
            max,
            seen: 0,
            nulls: 0,
        })
    }
}

impl Check for NullRatio {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        self.seen += 1;
        if matches!(observation.value, Value::Missing | Value::Null) {
            self.nulls += 1;
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        Some(std::mem::size_of::<Self>())
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let (seen, nulls) = (
            std::mem::take(&mut self.seen),
            std::mem::take(&mut self.nulls),
        );
        let max = self.max;
        let observed = (seen > 0).then(|| nulls as f64 / seen as f64);
        let (status, severity, message) = match observed {
            None => (
                Status::Error,
                Severity::Critical,
                "no record in the window could be read".to_string(),
            ),
            Some(ratio) if ratio <= max => (
                Status::Passed,
                Severity::Info,
                format!("null ratio {ratio:.4} is within {max}"),
            ),
            Some(ratio) => (
                Status::Failed,
                Severity::Warning,
                format!("null ratio {ratio:.4} is above {max}"),
            ),
        };
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(max),
            message,
            details: serde_json::Map::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{Check, Observation, RecordVerdict, Status, Value};

    use super::{NullRatio, NullRatioSettings};

    fn check(max_null_ratio: f64) -> NullRatio {
        NullRatio::new(&NullRatioSettings { max_null_ratio }).expect("valid settings")
    }

    fn verdict(check: &mut NullRatio, values: &[Value<'_>]) -> (Status, Option<f64>) {
        for (position, value) in (0..).zip(values) {
            check.observe(Observation::new(position, *value));
        }
        let outcome = check.finish();
        (outcome.status, outcome.observed)
    }

    #[test]
    fn passes_at_the_threshold_and_fails_above_it() {
        let mut check = check(0.5);
        let one = Value::Number(1.0);
        assert_eq!(
            verdict(&mut check, &[one, Value::Null]),
            (Status::Passed, Some(0.5))
        );
        assert_eq!(
            verdict(
                &mut check,
                &[Value::Missing, Value::Null, one, Value::Text("")]
            ),
            (Status::Passed, Some(0.5))
        );
        assert_eq!(
            verdict(&mut check, &[Value::Missing, Value::Null, one]),
            (Status::Failed, Some(2.0 / 3.0))
        );
    }

    #[test]
    fn a_record_without_the_field_or_with_null_breaks_the_rule() {
        let mut check = check(1.0);
        for (value, verdict) in [
            (Value::Missing, RecordVerdict::Violation),
            (Value::Null, RecordVerdict::Violation),
            (Value::Text(""), RecordVerdict::Pass),
            (Value::Number(0.0), RecordVerdict::Pass),
            (Value::Bool(false), RecordVerdict::Pass),
            (Value::Composite, RecordVerdict::Pass),
        ] {
            assert_eq!(
                check.observe(Observation::new(0, value)),
                verdict,
                "{value:?}"
            );
        }
    }

    #[test]
    fn cannot_decide_without_records() {
        assert_eq!(verdict(&mut check(0.5), &[]), (Status::Error, None));
    }

    #[test]
    fn rejects_a_ratio_outside_zero_to_one() {
        for max_null_ratio in [-0.1, 1.1, f64::NAN] {
            assert!(NullRatio::new(&NullRatioSettings { max_null_ratio }).is_err());
        }
    }
}
