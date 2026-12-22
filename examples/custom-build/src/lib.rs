// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! An example provider with one check, written against the public SDK only.
//!
//! The check, `multiple_of`, is for whole numbers that come in steps, such as prices in cents
//! that end in 0 or 5. How to build a binary with it is in `docs/building.md`.

use dqstream_sdk::{
    Check, Error, Observation, Outcome, Provider, RecordVerdict, Registry, Severity, Status, Value,
};
use serde::Deserialize;

/// Offers the check `multiple_of`.
#[derive(Debug, Clone, Copy)]
pub struct ExampleProvider;

impl Provider for ExampleProvider {
    fn name(&self) -> &'static str {
        "example"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_check("multiple_of", |settings| {
            Ok(Box::new(MultipleOf::new(&settings.parse()?)?))
        })
    }
}

/// Settings of a `kind: multiple_of` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipleOfSettings {
    /// What every number has to be a multiple of, at least 1.
    pub step: u32,
    /// The largest share of numbers that may break the rule, from 0 to 1; 0 if left out.
    #[serde(default)]
    pub max_ratio: f64,
}

/// Counts the numbers of a window that are not a multiple of the step.
#[derive(Debug)]
pub struct MultipleOf {
    /// What every number has to be a multiple of.
    step: u32,
    /// The largest share that passes.
    max: f64,
    /// Numbers of the current window.
    numbers: u64,
    /// Those that broke the rule.
    broken: u64,
}

impl MultipleOf {
    /// Takes the step and the limit from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - as written in the pipeline file.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `step` is 0 or `max_ratio` is not between 0 and 1.
    pub fn new(settings: &MultipleOfSettings) -> Result<Self, Error> {
        if settings.step == 0 {
            return Err(Error::Config("step must be at least 1".into()));
        }
        if !(0.0..=1.0).contains(&settings.max_ratio) {
            return Err(Error::Config(format!(
                "max_ratio must be between 0 and 1, not {}",
                settings.max_ratio
            )));
        }
        Ok(Self {
            step: settings.step,
            max: settings.max_ratio,
            numbers: 0,
            broken: 0,
        })
    }
}

impl Check for MultipleOf {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        let keeps = match observation.value {
            // Exact, however large the number is.
            Value::Integer(value) => value % i128::from(self.step) == 0,
            // `10.0` is a multiple of 5 too, though it was not written as a whole number.
            Value::Number(value) => value % f64::from(self.step) == 0.0,
            // Not a number: `null_ratio` is the check for what is missing.
            _ => return RecordVerdict::Pass,
        };
        self.numbers += 1;
        if keeps {
            RecordVerdict::Pass
        } else {
            self.broken += 1;
            RecordVerdict::Violation
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let numbers = std::mem::take(&mut self.numbers);
        let broken = std::mem::take(&mut self.broken);
        let observed = (numbers > 0).then(|| broken as f64 / numbers as f64);
        let (status, severity) = match observed {
            // Without a number there is nothing to decide.
            None => (Status::Error, Severity::Critical),
            Some(ratio) if ratio <= self.max => (Status::Passed, Severity::Info),
            Some(_) => (Status::Failed, Severity::Warning),
        };
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(self.max),
            // For people. It never holds a value of a record.
            message: format!(
                "{broken} of {numbers} numbers are not a multiple of {}",
                self.step
            ),
            details: serde_json::Map::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{
        Check, Error, Observation, Provider as _, RecordVerdict, Registry, Settings, Status, Value,
    };

    use super::ExampleProvider;

    fn build(settings: serde_json::Value) -> Result<Box<dyn Check>, Error> {
        let mut registry = Registry::default();
        ExampleProvider.register(&mut registry)?;
        registry.create_check("multiple_of", &Settings::new(settings))
    }

    #[test]
    fn reports_the_numbers_that_are_out_of_step_even_very_large_ones() {
        let mut check = build(serde_json::json!({ "step": 5, "max_ratio": 0.5 })).expect("a check");
        for (position, (value, verdict)) in (0..).zip([
            (Value::Integer(10), RecordVerdict::Pass),
            (Value::Integer(-5), RecordVerdict::Pass),
            (Value::Number(10.0), RecordVerdict::Pass),
            (Value::Number(2.5), RecordVerdict::Violation),
            // A double cannot hold this number, so it would be judged by another one.
            (Value::Integer(9_007_199_254_740_995), RecordVerdict::Pass),
            (
                Value::Integer(9_007_199_254_740_993),
                RecordVerdict::Violation,
            ),
            (Value::Missing, RecordVerdict::Pass),
            (Value::Text("7"), RecordVerdict::Pass),
        ]) {
            assert_eq!(
                check.observe(Observation::new(position, value)),
                verdict,
                "{value:?}"
            );
        }
        let outcome = check.finish();
        assert_eq!(outcome.status, Status::Passed);
        assert_eq!(outcome.observed, Some(2.0 / 6.0));
        // The next window knows nothing of this one.
        assert_eq!(check.finish().status, Status::Error);
    }

    #[test]
    fn fails_above_the_limit() {
        let mut check = build(serde_json::json!({ "step": 5 })).expect("a check");
        check.observe(Observation::new(0, Value::Integer(4)));
        assert_eq!(check.finish().status, Status::Failed);
    }

    #[test]
    fn refuses_settings_that_make_no_sense() {
        for settings in [
            serde_json::json!({}),
            serde_json::json!({ "step": 0 }),
            serde_json::json!({ "step": 5, "max_ratio": 2 }),
            serde_json::json!({ "step": 5, "typo": 1 }),
        ] {
            assert!(
                matches!(build(settings.clone()), Err(Error::Config(_))),
                "{settings}"
            );
        }
    }
}
