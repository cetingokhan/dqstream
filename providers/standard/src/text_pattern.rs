// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of text values that do not match a pattern or length bounds.

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value};
use regex::{Regex, RegexBuilder};
use serde::Deserialize;

/// Largest compiled program of the expression, in bytes. A pattern that needs more is refused.
const PROGRAM_LIMIT: usize = 2 * 1024 * 1024;

/// Largest cache the matcher may grow while it scans values, in bytes.
const CACHE_LIMIT: usize = 2 * 1024 * 1024;

/// Deepest nesting of groups a pattern may have.
const NESTING_LIMIT: u32 = 100;

/// The most bytes one Unicode scalar value takes in UTF-8.
const MOST_BYTES_PER_CHARACTER: usize = 4;

/// Settings of a `kind: text_pattern` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextPatternSettings {
    /// The expression that must match the entire text value.
    pub pattern: String,
    /// The least allowed number of Unicode scalar values.
    pub min_length: Option<usize>,
    /// The most allowed number of Unicode scalar values.
    pub max_length: Option<usize>,
    /// The largest share of checked text values that may break either rule, from 0 to 1.
    pub max_invalid_ratio: f64,
}

/// Counts text values that do not match the compiled pattern or length bounds.
#[derive(Debug)]
pub struct TextPattern {
    /// The expression compiled to match the entire text value.
    pattern: Regex,
    /// The least allowed number of Unicode scalar values.
    min_length: Option<usize>,
    /// The most allowed number of Unicode scalar values.
    max_length: Option<usize>,
    /// The largest share of invalid text values that passes.
    max_invalid_ratio: f64,
    /// Text values checked in the current window.
    seen: u64,
    /// Text values outside the pattern or length bounds.
    invalid: u64,
}

impl TextPattern {
    /// Compiles the pattern and takes the bounds and ratio from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the pattern, optional length bounds and largest invalid ratio that passes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the pattern cannot be compiled, the length bounds conflict,
    /// or `max_invalid_ratio` is not between 0 and 1.
    pub fn new(settings: &TextPatternSettings) -> Result<Self, Error> {
        let max_invalid_ratio = settings.max_invalid_ratio;
        if !(0.0..=1.0).contains(&max_invalid_ratio) {
            return Err(Error::Config(format!(
                "max_invalid_ratio must be between 0 and 1, not {max_invalid_ratio}"
            )));
        }
        if settings
            .min_length
            .zip(settings.max_length)
            .is_some_and(|(min, max)| min > max)
        {
            return Err(Error::Config(
                "min_length must not be greater than max_length".into(),
            ));
        }

        let compile = |expression: &str| {
            RegexBuilder::new(expression)
                .size_limit(PROGRAM_LIMIT)
                .dfa_size_limit(CACHE_LIMIT)
                .nest_limit(NESTING_LIMIT)
                .build()
                .map_err(|error| Error::Config(format!("pattern could not be compiled: {error}")))
        };
        // Alone first: a pattern such as `a)|(b` is only valid once it is wrapped in a group.
        compile(&settings.pattern)?;
        let pattern = compile(&format!(r"\A(?:{})\z", settings.pattern))?;

        Ok(Self {
            pattern,
            min_length: settings.min_length,
            max_length: settings.max_length,
            max_invalid_ratio,
            seen: 0,
            invalid: 0,
        })
    }
}

impl TextPattern {
    /// Whether the number of characters of `text` is outside the bounds. Characters are counted
    /// only where the number of bytes does not decide it.
    ///
    /// # Arguments
    ///
    /// * `text` - the value.
    fn length_out_of_bounds(&self, text: &str) -> bool {
        let bytes = text.len();
        // Every character takes from one to four bytes.
        let too_short = |min: usize| {
            bytes < min
                || (bytes <= min.saturating_mul(MOST_BYTES_PER_CHARACTER)
                    && text.chars().count() < min)
        };
        let too_long = |max: usize| {
            bytes / MOST_BYTES_PER_CHARACTER > max || (bytes > max && text.chars().count() > max)
        };
        self.min_length.is_some_and(too_short) || self.max_length.is_some_and(too_long)
    }
}

impl Check for TextPattern {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        let Value::Text(text) = observation.value else {
            return RecordVerdict::Pass;
        };
        self.seen += 1;

        let length_out_of_bounds = self.length_out_of_bounds(text);
        if length_out_of_bounds || !self.pattern.is_match(text) {
            self.invalid += 1;
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        // The limits set on the compiled program and on the cache it fills while matching. The
        // library applies them to parts of an expression, so this is an allowance and not a
        // proof; a simple pattern takes far less, but the library does not tell how much.
        Some(std::mem::size_of::<Self>() + PROGRAM_LIMIT + CACHE_LIMIT)
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let (seen, invalid) = (
            std::mem::take(&mut self.seen),
            std::mem::take(&mut self.invalid),
        );
        let max = self.max_invalid_ratio;
        let observed = (seen > 0).then(|| invalid as f64 / seen as f64);
        let (status, severity, message) = match observed {
            None => (
                Status::Error,
                Severity::Critical,
                "no text value in the window could be checked".to_string(),
            ),
            Some(ratio) if ratio <= max => (
                Status::Passed,
                Severity::Info,
                format!("text pattern violation ratio {ratio:.4} is within {max}"),
            ),
            Some(ratio) => (
                Status::Failed,
                Severity::Warning,
                format!("text pattern violation ratio {ratio:.4} is above {max}"),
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
    use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Status, Value};

    use super::{TextPattern, TextPatternSettings};

    fn check(
        pattern: &str,
        min_length: Option<usize>,
        max_length: Option<usize>,
        max_invalid_ratio: f64,
    ) -> TextPattern {
        TextPattern::new(&TextPatternSettings {
            pattern: pattern.to_string(),
            min_length,
            max_length,
            max_invalid_ratio,
        })
        .expect("valid settings")
    }

    fn window(check: &mut TextPattern, values: &[Value<'_>]) -> (Outcome, Vec<u128>) {
        let mut violations = Vec::new();
        for (position, value) in (0..).zip(values) {
            if check.observe(Observation::new(position, *value)) == RecordVerdict::Violation {
                violations.push(position);
            }
        }
        (check.finish(), violations)
    }

    #[test]
    fn text_pattern_reports_values_outside_the_full_pattern_or_length_bounds() {
        let mut check = check("[A-Z]{2}-[0-9]{2}", Some(5), Some(5), 0.5);
        let values = [
            Value::Text("AB-12"),
            Value::Text("AB-1"),
            Value::Text("ab-12"),
            Value::Text("prefix-AB-12"),
            Value::Text("CD-34"),
        ];

        let (outcome, violations) = window(&mut check, &values);
        assert_eq!(violations, [1, 2, 3]);
        assert_eq!(outcome.status, Status::Failed);
        assert_eq!(outcome.observed, Some(0.6));
        assert_eq!(outcome.threshold, Some(0.5));
    }

    #[test]
    fn text_pattern_uses_unicode_scalar_length_and_passes_at_the_ratio_limit() {
        let mut check = check("é", Some(1), Some(1), 0.5);
        let (outcome, violations) =
            window(&mut check, &[Value::Text("é"), Value::Text("e\u{301}")]);

        assert_eq!(violations, [1]);
        assert_eq!(outcome.status, Status::Passed);
        assert_eq!(outcome.observed, Some(0.5));
    }

    #[test]
    fn text_pattern_counts_only_text_and_resets_for_the_next_window() {
        let mut check = check("ok", None, None, 0.5);
        let non_text = [
            Value::Missing,
            Value::Null,
            Value::Bool(false),
            Value::Number(1.0),
            Value::Composite,
        ];
        let (outcome, violations) = window(&mut check, &non_text);
        assert_eq!(violations, [] as [u128; 0]);
        assert_eq!(outcome.status, Status::Error);
        assert_eq!(outcome.observed, None);

        let (first, violations) = window(&mut check, &[Value::Text("bad"), Value::Text("ok")]);
        assert_eq!(violations, [0]);
        assert_eq!((first.status, first.observed), (Status::Passed, Some(0.5)));

        let (second, violations) = window(
            &mut check,
            &[
                Value::Text("bad"),
                Value::Text("also bad"),
                Value::Text("ok"),
                Value::Text("still bad"),
            ],
        );
        assert_eq!(violations, [0, 1, 3]);
        assert_eq!(
            (second.status, second.observed),
            (Status::Failed, Some(0.75))
        );
    }

    #[test]
    fn text_pattern_decides_length_from_bytes_only_where_they_say_enough() {
        // Two bytes a character: the byte length alone is neither too short nor too long.
        let mut check = check(".*", Some(3), Some(4), 1.0);
        let values = [
            "éé",
            "ééé",
            "éééé",
            "ééééé",
            "",
            "abc",
            "abcde",
            "日日日日日日日日日日",
        ];
        let values: Vec<_> = values.iter().map(|text| Value::Text(text)).collect();
        let (_, violations) = window(&mut check, &values);
        // Too short: "éé", "" ; too long: "ééééé", "abcde", the ten characters.
        assert_eq!(violations, [0, 3, 4, 6, 7]);
    }

    #[test]
    fn text_pattern_matches_the_whole_value_whatever_the_alternatives() {
        let mut check = check("ab|cd", None, None, 1.0);
        let values = ["ab", "cd", "abx", "xcd", "abcd", ""];
        let values: Vec<_> = values.into_iter().map(Value::Text).collect();
        let (_, violations) = window(&mut check, &values);
        assert_eq!(violations, [2, 3, 4, 5]);
    }

    #[test]
    fn text_pattern_takes_one_length_bound_alone_and_the_flags_of_the_expression() {
        let texts = |check: &mut TextPattern, texts: &[&'static str]| {
            let values: Vec<_> = texts.iter().copied().map(Value::Text).collect();
            window(check, &values).1
        };
        assert_eq!(
            texts(&mut check(".*", Some(2), None, 1.0), &["a", "ab", "abc"]),
            [0]
        );
        assert_eq!(
            texts(&mut check(".*", None, Some(2), 1.0), &["a", "ab", "abc"]),
            [2]
        );
        // A line break needs `(?s)`, and `(?i)` ignores case.
        assert_eq!(texts(&mut check(".*", None, None, 1.0), &["a\nb"]), [0]);
        assert_eq!(
            texts(&mut check("(?s).*", None, None, 1.0), &["a\nb"]),
            [] as [u128; 0]
        );
        assert_eq!(
            texts(&mut check("(?i)ok", None, None, 1.0), &["OK", "oK", "no"]),
            [2]
        );
    }

    #[test]
    fn text_pattern_does_not_depend_on_the_order_of_values() {
        let values = ["AB-12", "AB-1", "ab-12", "CD-34", "x", "AB-123456"];
        let ratio = |texts: Vec<&str>| {
            let mut check = check("[A-Z]{2}-[0-9]{2}", Some(5), Some(5), 1.0);
            let values: Vec<_> = texts.into_iter().map(Value::Text).collect();
            window(&mut check, &values).0.observed
        };
        let mut reversed = values.to_vec();
        reversed.reverse();
        assert_eq!(ratio(values.to_vec()), ratio(reversed));
    }

    #[test]
    fn text_pattern_refuses_a_pattern_that_needs_too_much_memory() {
        for pattern in [r"\w{1000}", r"(\p{L}{100}){100}", &"(".repeat(200)] {
            let settings = TextPatternSettings {
                pattern: pattern.to_string(),
                min_length: None,
                max_length: None,
                max_invalid_ratio: 0.5,
            };
            assert!(
                matches!(TextPattern::new(&settings), Err(Error::Config(_))),
                "{pattern}"
            );
        }
    }

    #[test]
    fn text_pattern_rejects_invalid_expressions_and_settings() {
        for settings in [
            TextPatternSettings {
                pattern: "[".to_string(),
                min_length: None,
                max_length: None,
                max_invalid_ratio: 0.5,
            },
            // Valid only inside the group that makes it match the whole value.
            TextPatternSettings {
                pattern: "a)|(b".to_string(),
                min_length: None,
                max_length: None,
                max_invalid_ratio: 0.5,
            },
            TextPatternSettings {
                pattern: "ok".to_string(),
                min_length: Some(3),
                max_length: Some(2),
                max_invalid_ratio: 0.5,
            },
            TextPatternSettings {
                pattern: "ok".to_string(),
                min_length: None,
                max_length: None,
                max_invalid_ratio: f64::NAN,
            },
        ] {
            assert!(matches!(TextPattern::new(&settings), Err(Error::Config(_))));
        }
    }
}
