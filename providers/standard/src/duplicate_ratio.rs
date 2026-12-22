// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of values in a window that repeat an earlier value of the same window.
//!
//! The check remembers a 64-bit hash of each different value, never the value, so a long string
//! takes as much memory as a short one. `max_distinct_values` bounds how many it remembers. A
//! window with a value that could not be compared never passes. A record whose value is found to
//! repeat an earlier one breaks the rule, and is reported as such.

use std::{
    collections::HashSet,
    hash::{BuildHasher, Hasher, RandomState},
};

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value};
use serde::Deserialize;

/// `max_distinct_values`, if the settings do not say.
const DEFAULT_DISTINCT_VALUES: usize = 100_000;

/// The largest `max_distinct_values` that is accepted.
const MOST_DISTINCT_VALUES: usize = 10_000_000;

/// Below this many values, a window is compared with this number instead of its own size when
/// deciding whether `seen` gives memory back. The set itself can then shrink below it.
const SHRINK_FLOOR: usize = 1024;

/// 2 to the power of 53. From here on, different whole numbers can be the same `f64`.
const INEXACT_FROM: f64 = 9_007_199_254_740_992.0;

/// Settings of a `kind: duplicate_ratio` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DuplicateRatioSettings {
    /// The largest share that still passes, from 0 to 1.
    pub max_duplicate_ratio: f64,
    /// How many different values of one window are remembered, from 1 to 10,000,000.
    #[serde(default = "default_distinct_values")]
    pub max_distinct_values: usize,
}

/// The `max_distinct_values` of settings that leave it out.
fn default_distinct_values() -> usize {
    DEFAULT_DISTINCT_VALUES
}

/// Builds [`PrehashedHasher`]s for a set of values that are already keyed hashes.
#[derive(Debug, Clone, Copy, Default)]
struct Prehashed;

impl BuildHasher for Prehashed {
    type Hasher = PrehashedHasher;

    fn build_hasher(&self) -> PrehashedHasher {
        PrehashedHasher(0)
    }
}

/// The most bytes a set of `values` hashes takes, while it grows too.
///
/// The standard set holds a power of two of buckets, at most 7 of 8 of them used, each of 8 bytes
/// and a control byte. While it grows, the old table, half the size, is held as well.
///
/// # Arguments
///
/// * `values` - most hashes in the set.
fn set_bytes(values: usize) -> usize {
    /// Bytes of a bucket, its control byte included.
    const BUCKET: usize = std::mem::size_of::<u64>() + 1;
    /// Control bytes after the last bucket, and padding.
    const TAIL: usize = 32;
    let buckets = (values.saturating_mul(8) / 7 + 1)
        .next_power_of_two()
        .max(4);
    buckets.saturating_mul(BUCKET).saturating_mul(3) / 2 + 2 * TAIL
}

/// Uses the `u64` it is given as the hash, because a keyed hash needs no second hash.
#[derive(Debug)]
struct PrehashedHasher(u64);

impl Hasher for PrehashedHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    // Not reached for `u64` keys; folds the bytes in so that it is still a usable hasher.
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

/// A value as it is compared: values of different types are never the same.
#[derive(Debug, Hash)]
enum Key<'a> {
    /// A boolean.
    Bool(bool),
    /// The bits of a number, with `-0` written as `0`. Whole numbers below 2^53 are here too,
    /// so that `5` repeats `5.0`.
    Number(u64),
    /// A whole number of 2^53 or more, exactly.
    Integer(i128),
    /// A string.
    Text(&'a str),
}

/// What was counted in the current window.
#[derive(Debug, Default)]
struct Counts {
    /// Booleans, numbers and strings; missing, null and composite values are left out.
    values: u64,
    /// Values found to repeat an earlier one.
    duplicates: u64,
    /// Values that may be repeats or not, because no more values could be remembered.
    over_limit: u64,
    /// Numbers of 2^53 or more that did not arrive as exact whole numbers.
    inexact_numbers: u64,
}

/// Counts how often a value repeats within a window.
#[derive(Debug)]
pub struct DuplicateRatio {
    /// Largest share of duplicates that passes.
    max: f64,
    /// Most hashes that `seen` holds.
    limit: usize,
    /// Hashes with keys of its own, so that nobody can prepare values that collide.
    hasher: RandomState,
    /// Hashes of the different values of the current window, at most `limit` of them.
    // The keys are already keyed hashes, so the set does not hash them a second time.
    seen: HashSet<u64, Prehashed>,
    /// What was counted in the current window.
    counts: Counts,
}

impl DuplicateRatio {
    /// Takes the threshold and the limit from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the largest ratio that passes, and how many values to remember.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `max_duplicate_ratio` is not between 0 and 1, or
    /// `max_distinct_values` is not between 1 and 10,000,000.
    pub fn new(settings: &DuplicateRatioSettings) -> Result<Self, Error> {
        let max = settings.max_duplicate_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_duplicate_ratio must be between 0 and 1, not {max}"
            )));
        }
        let limit = settings.max_distinct_values;
        if !(1..=MOST_DISTINCT_VALUES).contains(&limit) {
            return Err(Error::Config(format!(
                "max_distinct_values must be between 1 and {MOST_DISTINCT_VALUES}, not {limit}"
            )));
        }
        Ok(Self {
            max,
            limit,
            hasher: RandomState::new(),
            seen: HashSet::with_hasher(Prehashed),
            counts: Counts::default(),
        })
    }
}

impl Check for DuplicateRatio {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        let key = match observation.value {
            Value::Bool(b) => Key::Bool(b),
            Value::Integer(n) => match observation.value.as_f64() {
                Some(double) if double.abs() < INEXACT_FROM => Key::Number(double.to_bits()),
                _ => Key::Integer(n),
            },
            // Adding zero turns -0 into 0, which is the same number.
            Value::Number(n) if n.abs() < INEXACT_FROM => Key::Number((n + 0.0).to_bits()),
            Value::Number(_) => {
                self.counts.values += 1;
                self.counts.inexact_numbers += 1;
                return RecordVerdict::Pass;
            }
            Value::Text(text) => Key::Text(text),
            // Missing, null and composite: there is no value to compare.
            _ => return RecordVerdict::Pass,
        };
        self.counts.values += 1;
        let hash = self.hasher.hash_one(key);
        let repeats = if self.seen.len() < self.limit {
            !self.seen.insert(hash)
        } else {
            let remembered = self.seen.contains(&hash);
            self.counts.over_limit += u64::from(!remembered);
            remembered
        };
        if repeats {
            self.counts.duplicates += 1;
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    fn memory_bound(&self, records: u64) -> Option<usize> {
        let values = usize::try_from(records).map_or(self.limit, |records| records.min(self.limit));
        Some(std::mem::size_of::<Self>() + set_bytes(values))
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let Counts {
            values,
            duplicates,
            over_limit,
            inexact_numbers,
        } = std::mem::take(&mut self.counts);
        let used = self.seen.len();
        self.seen.clear();
        // Keeps the memory for the next window, unless it is over 4 times what this one used.
        if self.seen.capacity() > 4 * used.max(SHRINK_FLOOR) {
            self.seen.shrink_to(2 * used);
        }

        let max = self.max;
        let unchecked = over_limit + inexact_numbers;
        // With unchecked values, this is the least the ratio can be.
        let ratio = (values > 0).then(|| duplicates as f64 / values as f64);
        let why = || {
            format!(
                "{unchecked} of {values} values could not be compared (over \
                 max_distinct_values: {over_limit}, inexact numbers of 2^53 or more: {inexact_numbers})"
            )
        };
        let (status, severity, observed, message) = match ratio {
            None => (
                Status::Error,
                Severity::Critical,
                None,
                "the window had no value to compare".to_string(),
            ),
            Some(ratio) if ratio > max => (
                Status::Failed,
                Severity::Warning,
                Some(ratio),
                if unchecked == 0 {
                    format!("duplicate ratio {ratio:.4} is above {max}")
                } else {
                    format!(
                        "duplicate ratio is at least {ratio:.4}, above {max}; {}",
                        why()
                    )
                },
            ),
            Some(ratio) if unchecked == 0 => (
                Status::Passed,
                Severity::Info,
                Some(ratio),
                format!("duplicate ratio {ratio:.4} is within {max}"),
            ),
            Some(_) => (Status::Error, Severity::Critical, None, why()),
        };
        let details = [
            ("duplicates", duplicates),
            ("over_limit", over_limit),
            ("inexact_numbers", inexact_numbers),
        ]
        .into_iter()
        .map(|(key, count)| (key.to_string(), count.into()))
        .collect();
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
    use dqstream_sdk::{Check, Observation, Outcome, RecordVerdict, Settings, Status, Value};

    use super::{DuplicateRatio, DuplicateRatioSettings};

    fn check(max_duplicate_ratio: f64, max_distinct_values: usize) -> DuplicateRatio {
        DuplicateRatio::new(&DuplicateRatioSettings {
            max_duplicate_ratio,
            max_distinct_values,
        })
        .expect("valid settings")
    }

    fn outcome(check: &mut DuplicateRatio, values: &[Value<'_>]) -> Outcome {
        for (position, value) in (0..).zip(values) {
            check.observe(Observation::new(position, *value));
        }
        check.finish()
    }

    fn verdict(check: &mut DuplicateRatio, values: &[Value<'_>]) -> (Status, Option<f64>) {
        let outcome = outcome(check, values);
        (outcome.status, outcome.observed)
    }

    fn texts<'a>(values: &[&'a str]) -> Vec<Value<'a>> {
        values.iter().map(|text| Value::Text(text)).collect()
    }

    #[test]
    fn passes_at_the_threshold_and_fails_above_it() {
        let mut check = check(0.5, 10);
        assert_eq!(
            verdict(&mut check, &texts(&["a", "b", "a", "b"])),
            (Status::Passed, Some(0.5))
        );
        // Every appearance after the first one is a duplicate.
        assert_eq!(
            verdict(&mut check, &texts(&["a", "a", "a"])),
            (Status::Failed, Some(2.0 / 3.0))
        );
    }

    /// Which of the values, by their place in the list, are reported.
    fn reported(check: &mut DuplicateRatio, values: &[Value<'_>]) -> Vec<u128> {
        (0..)
            .zip(values)
            .filter(|&(position, value)| {
                check.observe(Observation::new(position, *value)) == RecordVerdict::Violation
            })
            .map(|(position, _)| position)
            .collect()
    }

    #[test]
    fn reports_every_appearance_of_a_value_after_its_first() {
        let mut check = check(1.0, 10);
        assert_eq!(
            reported(&mut check, &texts(&["a", "a", "b", "a", "b"])),
            [1, 3, 4]
        );
        assert_eq!(check.finish().details["duplicates"], 3);
        // The next window knows nothing of this one.
        assert_eq!(reported(&mut check, &texts(&["a", "b"])), [] as [u128; 0]);
    }

    #[test]
    fn tells_large_whole_numbers_apart_and_small_ones_from_no_double() {
        let mut check = check(1.0, 10);
        let large = 9_007_199_254_740_992_i128;
        assert_eq!(
            reported(
                &mut check,
                &[
                    Value::Integer(large),
                    // The same double as the one before.
                    Value::Integer(large + 1),
                    Value::Integer(large + 1),
                    Value::Integer(-large),
                    Value::Integer(5),
                    Value::Number(5.0),
                    Value::Integer(0),
                    Value::Number(-0.0),
                ]
            ),
            [2, 5, 7]
        );
        assert_eq!(check.finish().status, Status::Passed);
    }

    #[test]
    fn reports_no_record_without_a_value_that_could_be_compared() {
        let large = Value::Number(1e19);
        let none = [Value::Missing, Value::Null, Value::Composite, large];
        assert_eq!(
            reported(&mut check(1.0, 10), &[none, none].concat()),
            [] as [u128; 0]
        );
        // Over the limit a new value is unknown, and a remembered one is still a repeat.
        assert_eq!(
            reported(&mut check(1.0, 1), &texts(&["a", "b", "b", "a"])),
            [3]
        );
    }

    fn distinct(count: u32) -> Vec<Value<'static>> {
        (0..count).map(|n| Value::Number(f64::from(n))).collect()
    }

    #[test]
    fn gives_memory_back_after_a_large_window_but_not_between_similar_ones() {
        let mut check = check(1.0, 1_000_000);
        outcome(&mut check, &distinct(200_000));
        let large = check.seen.capacity();
        assert!(large >= 200_000, "{large}");

        outcome(&mut check, &distinct(10));
        let small = check.seen.capacity();
        assert!(small < 10_000, "{small}");

        outcome(&mut check, &distinct(5_000));
        let steady = check.seen.capacity();
        for _ in 0..3 {
            outcome(&mut check, &distinct(5_000));
            assert_eq!(check.seen.capacity(), steady);
        }
    }

    #[test]
    fn forgets_the_values_of_the_window_before() {
        let mut check = check(0.0, 10);
        for _ in 0..2 {
            assert_eq!(
                verdict(&mut check, &texts(&["a", "b"])),
                (Status::Passed, Some(0.0))
            );
        }
    }

    #[test]
    fn leaves_out_missing_null_and_composite_values() {
        let mut check = check(0.5, 10);
        let none = [Value::Missing, Value::Null, Value::Composite];
        let mut values = [none, none].concat();
        values.extend(texts(&["a", "a"]));
        assert_eq!(verdict(&mut check, &values), (Status::Passed, Some(0.5)));
        assert_eq!(verdict(&mut check, &none), (Status::Error, None));
        assert_eq!(verdict(&mut check, &[]), (Status::Error, None));
    }

    #[test]
    fn tells_types_apart_but_not_the_two_zeros() {
        let mut check = check(0.0, 10);
        let different = [
            Value::Text("1"),
            Value::Number(1.0),
            Value::Bool(true),
            Value::Text("true"),
            Value::Text(""),
            Value::Number(0.0),
            Value::Bool(false),
        ];
        assert_eq!(verdict(&mut check, &different), (Status::Passed, Some(0.0)));
        assert_eq!(
            verdict(&mut check, &[Value::Number(0.0), Value::Number(-0.0)]),
            (Status::Failed, Some(0.5))
        );
    }

    #[test]
    fn compares_long_strings() {
        let long = "x".repeat(1 << 20);
        let (one, other) = (format!("{long}1"), format!("{long}2"));
        assert_eq!(
            verdict(&mut check(0.0, 10), &texts(&[&one, &other, &one])),
            (Status::Failed, Some(1.0 / 3.0))
        );
    }

    #[test]
    fn a_window_that_just_fits_the_limit_is_decided() {
        assert_eq!(
            verdict(&mut check(0.5, 2), &texts(&["a", "b", "a", "b"])),
            (Status::Passed, Some(0.5))
        );
    }

    #[test]
    fn never_passes_with_more_values_than_the_limit() {
        let mut check = check(0.5, 2);
        let over = outcome(&mut check, &texts(&["a", "b", "a", "c"]));
        assert_eq!((over.status, over.observed), (Status::Error, None));
        assert_eq!(over.details["duplicates"], 1);
        assert_eq!(over.details["over_limit"], 1);
        assert!(over.message.contains("max_distinct_values"), "{over:?}");
        // The next window starts with room again.
        assert_eq!(
            verdict(&mut check, &texts(&["c", "d"])),
            (Status::Passed, Some(0.0))
        );
    }

    #[test]
    fn fails_over_the_limit_when_what_was_found_is_already_too_much() {
        // Remembered values are still recognized once the limit is reached.
        let outcome = outcome(&mut check(0.25, 1), &texts(&["a", "b", "a", "a"]));
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Failed, Some(0.5))
        );
        assert!(outcome.message.contains("at least 0.5000"), "{outcome:?}");
    }

    #[test]
    fn does_not_guess_about_numbers_too_large_to_be_exact() {
        let mut check = check(0.0, 10);
        let largest_exact = Value::Number(9_007_199_254_740_991.0);
        assert_eq!(
            verdict(&mut check, &[largest_exact]),
            (Status::Passed, Some(0.0))
        );
        for large in [9_007_199_254_740_992.0, -1e19] {
            let outcome = outcome(&mut check, &[Value::Number(large), Value::Number(large)]);
            assert_eq!((outcome.status, outcome.observed), (Status::Error, None));
            assert_eq!(outcome.details["inexact_numbers"], 2);
        }
    }

    #[test]
    fn remembers_no_more_values_than_the_limit() {
        let limit = 1_000;
        let mut check = check(1.0, limit);
        for number in 0..100_000 {
            check.observe(Observation::new(0, Value::Number(f64::from(number))));
        }
        assert_eq!(check.seen.len(), limit);
        assert!(
            check.seen.capacity() < 2 * limit,
            "{}",
            check.seen.capacity()
        );
    }

    #[test]
    fn remembers_a_hundred_thousand_values_unless_told_otherwise() {
        let settings: DuplicateRatioSettings =
            Settings::new(serde_json::json!({ "max_duplicate_ratio": 0 }))
                .parse()
                .expect("valid settings");
        assert_eq!(settings.max_distinct_values, 100_000);
    }

    #[test]
    fn refuses_settings_out_of_range() {
        for (max_duplicate_ratio, max_distinct_values) in [
            (-0.1, 1),
            (1.1, 1),
            (f64::NAN, 1),
            (0.0, 0),
            (0.0, 10_000_001),
        ] {
            let settings = DuplicateRatioSettings {
                max_duplicate_ratio,
                max_distinct_values,
            };
            assert!(DuplicateRatio::new(&settings).is_err(), "{settings:?}");
        }
    }
}
