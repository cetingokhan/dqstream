// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Properties of the ratios and violation counts of `null_ratio` and `duplicate_ratio`, for any
//! values of a window.

use std::collections::BTreeSet;

use dqstream_provider_standard::{
    DuplicateRatio, DuplicateRatioSettings, NullRatio, NullRatioSettings,
};
use dqstream_sdk::{Check, Observation, Outcome, RecordVerdict, Status, Value};
use proptest::{collection::vec, prelude::*};

/// A value of a field that the test owns, so that it can be lent to a check as a [`Value`].
#[derive(Debug, Clone)]
enum Field {
    Missing,
    Null,
    Composite,
    Bool(bool),
    Number(f64),
    Text(String),
}

impl Field {
    fn lend(&self) -> Value<'_> {
        match self {
            Self::Missing => Value::Missing,
            Self::Null => Value::Null,
            Self::Composite => Value::Composite,
            Self::Bool(b) => Value::Bool(*b),
            Self::Number(n) => Value::Number(*n),
            Self::Text(text) => Value::Text(text),
        }
    }

    /// What two values have to share to repeat each other; `None` if there is nothing to
    /// compare, or the number is too large to be told apart from its neighbours.
    fn identity(&self) -> Option<(u8, String)> {
        match self {
            Self::Bool(b) => Some((0, b.to_string())),
            Self::Number(n) if n.abs() < 9_007_199_254_740_992.0 => {
                // Adding zero turns -0 into 0.
                Some((1, (n + 0.0).to_string()))
            }
            Self::Text(text) => Some((2, text.clone())),
            _ => None,
        }
    }

    /// Whether `duplicate_ratio` counts it among the values of the window.
    fn is_value(&self) -> bool {
        matches!(self, Self::Bool(_) | Self::Number(_) | Self::Text(_))
    }
}

/// Few different values, so that windows have repeats, and the awkward ones.
fn field() -> impl Strategy<Value = Field> {
    prop_oneof![
        Just(Field::Missing),
        Just(Field::Null),
        Just(Field::Composite),
        any::<bool>().prop_map(Field::Bool),
        (-3_i8..4).prop_map(|n| Field::Number(f64::from(n))),
        Just(Field::Number(-0.0)),
        Just(Field::Number(0.5)),
        Just(Field::Number(9_007_199_254_740_992.0)),
        Just(Field::Number(-1e19)),
        any::<f64>().prop_map(Field::Number),
        "[ab01é]{0,2}".prop_map(Field::Text),
        any::<String>().prop_map(Field::Text),
    ]
}

/// A threshold; many are exactly a ratio that a small window can have.
fn threshold() -> impl Strategy<Value = f64> {
    prop_oneof![
        (0_u8..=12, 1_u8..=12)
            .prop_map(|(part, whole)| f64::from(part.min(whole)) / f64::from(whole)),
        0.0..=1.0,
    ]
}

/// The outcome of one window, and the places of the records that broke the rule.
fn window(check: &mut dyn Check, fields: &[Field]) -> (Outcome, Vec<usize>) {
    let mut broken = Vec::new();
    for (place, field) in fields.iter().enumerate() {
        let observation = Observation::new(place as u128, field.lend());
        if check.observe(observation) == RecordVerdict::Violation {
            broken.push(place);
        }
    }
    (check.finish(), broken)
}

fn null_ratio(max_null_ratio: f64) -> NullRatio {
    NullRatio::new(&NullRatioSettings { max_null_ratio }).expect("valid settings")
}

fn duplicate_ratio(max_duplicate_ratio: f64, max_distinct_values: usize) -> DuplicateRatio {
    DuplicateRatio::new(&DuplicateRatioSettings {
        max_duplicate_ratio,
        max_distinct_values,
    })
    .expect("valid settings")
}

#[expect(clippy::cast_precision_loss, reason = "windows of a few records")]
fn share(part: usize, whole: usize) -> f64 {
    part as f64 / whole as f64
}

/// A window and the same one in another order.
fn two_orders() -> impl Strategy<Value = (Vec<Field>, Vec<Field>)> {
    vec(field(), 0..30).prop_flat_map(|fields| (Just(fields.clone()), Just(fields).prop_shuffle()))
}

proptest! {
    #[test]
    fn null_ratio_is_the_share_of_missing_and_null_values(
        fields in vec(field(), 0..40),
        max in threshold(),
    ) {
        let (outcome, broken) = window(&mut null_ratio(max), &fields);
        let nulls: Vec<usize> = (0..fields.len())
            .filter(|&place| matches!(fields[place], Field::Missing | Field::Null))
            .collect();
        prop_assert_eq!(&broken, &nulls);
        prop_assert_eq!(outcome.threshold, Some(max));
        if fields.is_empty() {
            prop_assert_eq!((outcome.status, outcome.observed), (Status::Error, None));
        } else {
            let ratio = share(nulls.len(), fields.len());
            prop_assert!((0.0..=1.0).contains(&ratio));
            prop_assert_eq!(outcome.observed, Some(ratio));
            let status = if ratio <= max { Status::Passed } else { Status::Failed };
            prop_assert_eq!(outcome.status, status);
        }
    }

    #[test]
    fn duplicate_ratio_never_claims_more_than_is_true(
        fields in vec(field(), 0..40),
        max in threshold(),
        limit in 1_usize..12,
    ) {
        let (outcome, broken) = window(&mut duplicate_ratio(max, limit), &fields);

        let values = fields.iter().filter(|field| field.is_value()).count();
        let comparable: Vec<_> = fields.iter().filter_map(Field::identity).collect();
        let distinct = comparable.iter().collect::<BTreeSet<_>>().len();
        let repeats = comparable.len() - distinct;
        let inexact = values - comparable.len();

        // Every record reported is a repeat of an earlier one, and they are all counted.
        for &place in &broken {
            let identity = fields[place].identity();
            prop_assert!(identity.is_some());
            prop_assert!(fields[..place].iter().any(|earlier| earlier.identity() == identity));
        }
        prop_assert_eq!(&outcome.details["duplicates"], &serde_json::json!(broken.len()));
        prop_assert_eq!(&outcome.details["inexact_numbers"], &serde_json::json!(inexact));
        prop_assert!(broken.len() <= repeats);

        let all_compared = inexact == 0 && distinct <= limit;
        if distinct <= limit {
            prop_assert_eq!(broken.len(), repeats);
        }
        match outcome.status {
            Status::Passed => {
                prop_assert!(all_compared);
                prop_assert_eq!(outcome.observed, Some(share(repeats, values)));
                prop_assert!(share(repeats, values) <= max);
            }
            Status::Failed => {
                prop_assert_eq!(outcome.observed, Some(share(broken.len(), values)));
                prop_assert!(share(broken.len(), values) > max);
            }
            Status::Error => {
                prop_assert_eq!(outcome.observed, None);
                prop_assert!(values == 0 || broken.len() < values);
                // It only gives up when there was something it could not compare.
                prop_assert!(values == 0 || !all_compared);
            }
        }
    }

    #[test]
    fn the_order_within_a_window_changes_no_ratio(
        (fields, shuffled) in two_orders(),
        max in threshold(),
    ) {
        let verdict = |check: &mut dyn Check, fields: &[Field]| {
            let (outcome, broken) = window(check, fields);
            (outcome, broken.len())
        };
        prop_assert_eq!(
            verdict(&mut null_ratio(max), &fields),
            verdict(&mut null_ratio(max), &shuffled)
        );
        // With room for every value; over the limit the order decides which are remembered.
        prop_assert_eq!(
            verdict(&mut duplicate_ratio(max, 100), &fields),
            verdict(&mut duplicate_ratio(max, 100), &shuffled)
        );
    }

    #[test]
    fn a_window_knows_nothing_of_the_one_before(
        first in vec(field(), 0..20),
        second in vec(field(), 0..20),
        max in threshold(),
        limit in 1_usize..6,
    ) {
        let mut used = null_ratio(max);
        window(&mut used, &first);
        prop_assert_eq!(window(&mut used, &second), window(&mut null_ratio(max), &second));

        let mut used = duplicate_ratio(max, limit);
        window(&mut used, &first);
        prop_assert_eq!(
            window(&mut used, &second),
            window(&mut duplicate_ratio(max, limit), &second)
        );
    }
}
