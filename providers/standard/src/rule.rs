// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A rule over several fields of a record, written as an expression in the pipeline file.
//!
//! It is the reference for a check that looks at more than one field: a few counters, a verdict
//! in `finish`, and no record kept.

use dqstream_sdk::{
    Error, Outcome, RecordCheck, RecordObservation, RecordVerdict, Severity, Status,
};
use serde::Deserialize;

use crate::expression::Expression;

/// Settings of a `kind: rule` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSettings {
    /// Which records are judged: those that meet this condition. All of them if not set.
    #[serde(default)]
    pub when: Option<String>,
    /// The condition that a judged record has to meet.
    pub expect: String,
    /// The largest share of the judged records that may break the rule, from 0 to 1.
    pub max_violation_ratio: f64,
}

/// Counts the records that do not meet a condition.
#[derive(Debug)]
pub struct Rule {
    /// Which records are judged, if not all.
    when: Option<Expression>,
    /// What a judged record has to meet.
    expect: Expression,
    /// Largest share of the judged records that may break the rule.
    max: f64,
    /// What was seen of the current window.
    counts: Counts,
}

/// What a [`Rule`] counts in a window.
#[derive(Debug, Default)]
struct Counts {
    /// Records that were read.
    seen: u64,
    /// Of those, records that `when` does not decide about.
    unmatched: u64,
    /// Of those seen, records that `when` selects.
    judged: u64,
    /// Of those judged, records that do not meet `expect`.
    broken: u64,
    /// Of those broken, records that `expect` does not decide about.
    undecided: u64,
}

impl Rule {
    /// Reads the expressions.
    ///
    /// # Arguments
    ///
    /// * `settings` - the expressions and the largest ratio that passes.
    /// * `fields` - the names of the fields, in the order in which their values are given.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if an expression cannot be used, or if `max_violation_ratio` is
    /// not between 0 and 1.
    pub fn new(settings: &RuleSettings, fields: &[&str]) -> Result<Self, Error> {
        let max = settings.max_violation_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_violation_ratio must be between 0 and 1, not {max}"
            )));
        }
        let read = |key: &str, text: &str| {
            Expression::new(text, fields).map_err(|e| match e {
                Error::Config(e) => Error::Config(format!("{key}: {e}")),
                other => other,
            })
        };
        Ok(Self {
            when: settings
                .when
                .as_deref()
                .map(|text| read("when", text))
                .transpose()?,
            expect: read("expect", &settings.expect)?,
            max,
            counts: Counts::default(),
        })
    }
}

impl RecordCheck for Rule {
    fn observe(&mut self, observation: RecordObservation<'_>) -> RecordVerdict {
        let counts = &mut self.counts;
        counts.seen += 1;
        if let Some(when) = &self.when {
            match when.holds(observation.values) {
                Some(true) => {}
                Some(false) => return RecordVerdict::Pass,
                None => {
                    counts.unmatched += 1;
                    return RecordVerdict::Pass;
                }
            }
        }
        counts.judged += 1;
        let holds = self.expect.holds(observation.values);
        if holds == Some(true) {
            return RecordVerdict::Pass;
        }
        counts.broken += 1;
        counts.undecided += u64::from(holds.is_none());
        RecordVerdict::Violation
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        let when = self.when.as_ref().map_or(0, Expression::heap_bytes);
        Some(size_of::<Self>() + when + self.expect.heap_bytes())
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let counts = std::mem::take(&mut self.counts);
        let max = self.max;
        let observed = (counts.judged > 0).then(|| counts.broken as f64 / counts.judged as f64);
        let (status, severity, message) = match observed {
            None if counts.seen == 0 => (
                Status::Error,
                Severity::Critical,
                "no record in the window could be read".to_string(),
            ),
            None => (
                Status::Error,
                Severity::Info,
                "no record in the window meets the condition in when".to_string(),
            ),
            Some(ratio) if ratio <= max => (
                Status::Passed,
                Severity::Info,
                format!("violation ratio {ratio:.4} is within {max}"),
            ),
            Some(ratio) => (
                Status::Failed,
                Severity::Warning,
                format!("violation ratio {ratio:.4} is above {max}"),
            ),
        };
        let mut details = serde_json::Map::new();
        details.insert("judged".into(), counts.judged.into());
        details.insert("undecided".into(), counts.undecided.into());
        if self.when.is_some() {
            details.insert("when_undecided".into(), counts.unmatched.into());
        }
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(max),
            message,
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{
        Error, Outcome, RecordCheck, RecordObservation, RecordVerdict, Severity, Status, Value,
    };

    use super::{Rule, RuleSettings};

    const FIELDS: [&str; 2] = ["amount", "currency"];

    fn settings(when: Option<&str>, expect: &str, max_violation_ratio: f64) -> RuleSettings {
        RuleSettings {
            when: when.map(String::from),
            expect: expect.into(),
            max_violation_ratio,
        }
    }

    fn euros() -> Rule {
        let settings = settings(Some("currency == 'EUR'"), "amount > 0", 0.5);
        Rule::new(&settings, &FIELDS).expect("valid settings")
    }

    /// One window: which records broke the rule, and the outcome.
    fn window(rule: &mut Rule, records: &[[Value<'_>; 2]]) -> (Vec<usize>, Outcome) {
        let broken = (0..records.len())
            .filter(|&n| {
                let observation = RecordObservation::new(n as u128, &records[n]);
                rule.observe(observation) == RecordVerdict::Violation
            })
            .collect();
        (broken, rule.finish())
    }

    const EUR: Value<'_> = Value::Text("EUR");
    const USD: Value<'_> = Value::Text("USD");

    #[test]
    fn judges_only_the_records_that_when_selects() {
        let mut rule = euros();
        let (broken, outcome) = window(
            &mut rule,
            &[
                [Value::Integer(5), EUR],
                [Value::Integer(-5), EUR],
                [Value::Integer(-5), USD],
                [Value::Integer(-5), Value::Missing],
            ],
        );
        assert_eq!(broken, [1]);
        assert_eq!(outcome.status, Status::Passed, "at the limit");
        assert_eq!(outcome.observed, Some(0.5));
        assert_eq!(outcome.threshold, Some(0.5));
        assert_eq!(outcome.details["judged"], 2);
        assert_eq!(outcome.details["undecided"], 0);
        assert_eq!(outcome.details["when_undecided"], 1);

        // The next window starts from nothing.
        let (broken, outcome) = window(&mut rule, &[[Value::Integer(0), EUR]]);
        assert_eq!(broken, [0]);
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Failed, Some(1.0))
        );
        assert_eq!(outcome.details["judged"], 1);
    }

    #[test]
    fn a_judged_record_that_cannot_be_decided_breaks_the_rule() {
        let (broken, outcome) = window(
            &mut euros(),
            &[
                [Value::Missing, EUR],
                [Value::Text("5"), EUR],
                [Value::Null, EUR],
                [Value::Integer(1), EUR],
            ],
        );
        assert_eq!(broken, [0, 1, 2]);
        assert_eq!(outcome.details["undecided"], 3);
        assert_eq!(outcome.status, Status::Failed);
    }

    #[test]
    fn cannot_decide_without_a_judged_record() {
        let (_, outcome) = window(&mut euros(), &[]);
        assert_eq!(
            (outcome.status, outcome.severity),
            (Status::Error, Severity::Critical)
        );
        let (_, outcome) = window(&mut euros(), &[[Value::Integer(1), USD]]);
        assert_eq!(
            (outcome.status, outcome.severity, outcome.observed),
            (Status::Error, Severity::Info, None)
        );
    }

    #[test]
    fn refuses_settings_and_names_the_key() {
        for (settings, expected) in [
            (settings(None, "amount > 0", 1.5), "max_violation_ratio"),
            (settings(None, "amount >", 0.5), "expect: 'amount >'"),
            (settings(Some("x > 0"), "amount > 0", 0.5), "when: 'x > 0'"),
        ] {
            let Err(Error::Config(message)) = Rule::new(&settings, &FIELDS) else {
                panic!("{settings:?} was accepted");
            };
            assert!(message.contains(expected), "{message}");
        }
    }
}
