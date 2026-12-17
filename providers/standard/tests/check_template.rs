// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A starting point for a new check: copy the parts you need. See `docs/writing-a-check.md`.
//!
//! The check here is the share of records whose field is an empty string. It uses only what a
//! provider outside this repository can use, and `cargo test` runs it, so it stays correct.

use dqstream_sdk::{
    Check, Error, Observation, Outcome, Provider, RecordVerdict, Registry, Settings, Severity,
    Status, Value,
};
use serde::Deserialize;

/// Settings of the check, as written under `config` in the pipeline file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyRatioSettings {
    /// The largest share that still passes, from 0 to 1.
    max_empty_ratio: f64,
}

/// A few counters for the current window. Never keep the values themselves.
struct EmptyRatio {
    max: f64,
    seen: u32,
    empty: u32,
}

impl EmptyRatio {
    /// Refuse settings that make no sense here, so that the engine does not start with them.
    fn new(settings: &EmptyRatioSettings) -> Result<Self, Error> {
        let max = settings.max_empty_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_empty_ratio must be between 0 and 1, not {max}"
            )));
        }
        Ok(Self {
            max,
            seen: 0,
            empty: 0,
        })
    }
}

impl Check for EmptyRatio {
    /// Called once for every record of the window; keep it cheap. Answer `Violation` for a
    /// record that breaks the rule: the result counts it, and names it only if the pipeline file
    /// sets a limit.
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        self.seen += 1;
        if observation.value == Value::Text("") {
            self.empty += 1;
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    /// Gives the verdict and clears the counters for the next window.
    fn finish(&mut self) -> Outcome {
        let seen = std::mem::take(&mut self.seen);
        let empty = std::mem::take(&mut self.empty);
        let observed = (seen > 0).then(|| f64::from(empty) / f64::from(seen));
        let (status, severity, message) = match observed {
            None => (
                Status::Error,
                Severity::Critical,
                "no record in the window could be read",
            ),
            Some(ratio) if ratio <= self.max => {
                (Status::Passed, Severity::Info, "within the limit")
            }
            Some(_) => (Status::Failed, Severity::Warning, "too many empty strings"),
        };
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(self.max),
            message: message.to_string(),
            details: serde_json::Map::new(),
        }
    }
}

/// Offers the check under a `kind`.
struct TemplateProvider;

impl Provider for TemplateProvider {
    fn name(&self) -> &'static str {
        "template"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_check("empty_ratio", |settings| {
            Ok(Box::new(EmptyRatio::new(&settings.parse()?)?))
        })
    }
}

/// Builds the check the way the engine does: by kind, from its settings.
fn build(settings: serde_json::Value) -> Result<Box<dyn Check>, Error> {
    let mut registry = Registry::default();
    TemplateProvider.register(&mut registry)?;
    registry.create_check("empty_ratio", &Settings::new(settings))
}

fn verdict(check: &mut dyn Check, values: &[Value<'_>]) -> (Status, Option<f64>) {
    for (position, value) in (0..).zip(values) {
        check.observe(Observation::new(position, *value));
    }
    let outcome = check.finish();
    (outcome.status, outcome.observed)
}

#[test]
fn passes_at_the_limit_and_fails_above_it() {
    let mut check = build(serde_json::json!({ "max_empty_ratio": 0.5 })).expect("a check");
    let (empty, full) = (Value::Text(""), Value::Text("x"));

    assert_eq!(
        verdict(check.as_mut(), &[empty, full]),
        (Status::Passed, Some(0.5))
    );
    // The first window left nothing behind.
    assert_eq!(
        verdict(check.as_mut(), &[empty]),
        (Status::Failed, Some(1.0))
    );
}

#[test]
fn says_which_record_breaks_the_rule() {
    let mut check = build(serde_json::json!({ "max_empty_ratio": 0.5 })).expect("a check");
    assert_eq!(
        check.observe(Observation::new(7, Value::Text(""))),
        RecordVerdict::Violation
    );
    assert_eq!(
        check.observe(Observation::new(8, Value::Text("x"))),
        RecordVerdict::Pass
    );
}

#[test]
fn says_when_it_cannot_decide() {
    let mut check = build(serde_json::json!({ "max_empty_ratio": 0.5 })).expect("a check");
    assert_eq!(verdict(check.as_mut(), &[]), (Status::Error, None));
}

#[test]
fn refuses_settings_it_does_not_understand() {
    for settings in [
        serde_json::json!({}),
        serde_json::json!({ "max_empty_ratio": 2 }),
        serde_json::json!({ "max_empty_ratio": 0.5, "typo": 1 }),
    ] {
        assert!(build(settings.clone()).is_err(), "{settings}");
    }
}
