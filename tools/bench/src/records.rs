// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The records of the reference load, and which of their values are null.
//!
//! Record `n` of a lane is one of [`TEMPLATES`] prepared records, chosen by `n` and the lane, so
//! its bytes and its nulls are known without keeping what was sent.

/// Size of every record.
pub(crate) const RECORD_BYTES: usize = 1024;

/// Names of the first fields; further ones are called `field05`, `field06` and so on.
const NAMES: [&str; 5] = ["amount", "price", "currency", "segment", "items"];

/// Prepared records; a multiple of [`NULL_EVERY`], so that the nulls go on evenly.
const TEMPLATES: u64 = 1000;
/// One value in this many is null.
const NULL_EVERY: u64 = 20;
/// Different values of a numeric field, counting those that are null; [`TEMPLATES`] is a multiple.
const VALUES: u64 = 500;
/// How far the templates of neighboring lanes are apart.
const LANE_SHIFT: u64 = 13;

/// The name of a field.
///
/// # Arguments
///
/// * `field` - its number, from 0.
pub(crate) fn field_name(field: usize) -> String {
    NAMES
        .get(field)
        .map_or_else(|| format!("field{field:02}"), |name| (*name).to_string())
}

/// Whether a field holds text; the others hold numbers. Either may be null.
///
/// # Arguments
///
/// * `field` - its number, from 0.
pub(crate) fn holds_text(field: usize) -> bool {
    field == 2 || field == 3
}

/// The template a record of a lane is made from, counted on without wrapping.
///
/// # Arguments
///
/// * `lane` - the lane of the record, counted over all topics.
/// * `number` - the record's position in the lane.
fn template(lane: u64, number: u64) -> u64 {
    number + lane * LANE_SHIFT
}

/// Where the nulls of a field start, so that fields are not null in the same records.
///
/// # Arguments
///
/// * `field` - its number, from 0.
fn salt(field: usize) -> u64 {
    (field as u64 * 3) % NULL_EVERY
}

/// How many of a lane's records from `first` to `last`, both included, hold null in a field.
///
/// # Arguments
///
/// * `lane` - the lane, counted over all topics.
/// * `field` - number of the field.
/// * `first` - position of the first record.
/// * `last` - position of the last record, at least `first`.
pub(crate) fn nulls(lane: u64, field: usize, first: u64, last: u64) -> u64 {
    let from = template(lane, first) + salt(field);
    let to = template(lane, last) + salt(field);
    to / NULL_EVERY + 1 - from.div_ceil(NULL_EVERY)
}

/// How many different values, null left out, a field holds in a lane's records from `first` to
/// `last`, both included.
///
/// # Arguments
///
/// * `lane` - the lane, counted over all topics.
/// * `field` - number of the field.
/// * `first` - position of the first record.
/// * `last` - position of the last record, at least `first`.
pub(crate) fn distinct(lane: u64, field: usize, first: u64, last: u64) -> u64 {
    if holds_text(field) {
        return u64::from(nulls(lane, field, first, last) < last - first + 1);
    }
    // The values start over after `VALUES` templates, nulls included.
    let start = template(lane, first);
    (start..=start + (last - first).min(VALUES - 1))
        .filter(|template| !(template + salt(field)).is_multiple_of(NULL_EVERY))
        .count() as u64
}

/// The prepared records.
#[derive(Debug)]
pub(crate) struct Records {
    /// One payload per template.
    payloads: Vec<Vec<u8>>,
}

impl Records {
    /// Prepares records with `fields` checked fields. The padding comes before all but the first
    /// two, so that the whole record has to be read.
    ///
    /// # Arguments
    ///
    /// * `fields` - how many fields the records have, at least 2.
    pub(crate) fn new(fields: usize) -> Self {
        let payloads = (0..TEMPLATES)
            .map(|template| {
                let pair = |field: usize| {
                    let value = if (template + salt(field)).is_multiple_of(NULL_EVERY) {
                        "null".to_string()
                    } else if holds_text(field) {
                        r#""standard""#.to_string()
                    } else {
                        format!("{}.25", template % VALUES)
                    };
                    format!(r#""{}":{value}"#, field_name(field))
                };
                let head = format!(
                    r#"{{"id":"order-{template:06}","payload":{{{},{},"pad":""#,
                    pair(0),
                    pair(1)
                );
                let rest: Vec<String> = (2..fields).map(pair).collect();
                let tail = format!(r#"",{}}}}}"#, rest.join(","));
                let pad = "x".repeat(RECORD_BYTES.saturating_sub(head.len() + tail.len()));
                format!("{head}{pad}{tail}").into_bytes()
            })
            .collect();
        Self { payloads }
    }

    /// The bytes of a record.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane, counted over all topics.
    /// * `number` - the record's position in the lane.
    pub(crate) fn payload(&self, lane: u64, number: u64) -> &[u8] {
        let index = usize::try_from(template(lane, number) % TEMPLATES).unwrap_or(0);
        &self.payloads[index]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{RECORD_BYTES, Records, distinct, field_name, nulls};

    #[test]
    fn counts_the_nulls_that_the_records_hold() {
        let records = Records::new(20);
        for (lane, field, first, last) in [(0, 0, 0, 999), (1, 4, 7, 7), (95, 19, 990, 2_500)] {
            let name = field_name(field);
            let counted = (first..=last)
                .filter(|&number| {
                    let record: serde_json::Value =
                        serde_json::from_slice(records.payload(lane, number)).expect("JSON");
                    record["payload"][&name].is_null()
                })
                .count();
            assert_eq!(nulls(lane, field, first, last), counted as u64);
        }
    }

    #[test]
    fn counts_the_different_values_that_the_records_hold() {
        let records = Records::new(5);
        for (lane, field, first, last) in [
            (0, 0, 0, 0),
            (0, 0, 1, 40),
            (2, 1, 700, 1_300),
            (1, 4, 7, 5_000),
            (0, 2, 3, 900),
            (0, 2, 14, 14),
        ] {
            let name = field_name(field);
            let values: HashSet<String> = (first..=last)
                .filter_map(|number| {
                    let record: serde_json::Value =
                        serde_json::from_slice(records.payload(lane, number)).expect("JSON");
                    let value = &record["payload"][&name];
                    (!value.is_null()).then(|| value.to_string())
                })
                .collect();
            assert_eq!(distinct(lane, field, first, last), values.len() as u64);
        }
    }

    #[test]
    fn records_have_the_reference_size() {
        for fields in [5, 20] {
            assert_eq!(Records::new(fields).payload(2, 3).len(), RECORD_BYTES);
        }
    }
}
