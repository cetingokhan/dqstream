// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Record shapes of the `core` measurement besides the reference record.
//!
//! The reference record is one string of padding and five fields, which `serde_json` skips on its
//! fastest path. These are the shapes that are slower to read, with the same five checked fields,
//! the same size and the same one null in twenty.

use crate::records::{RECORD_BYTES, field_name, holds_text};

/// Prepared records of a shape; more than a check keeps distinct values, so that
/// `duplicate_ratio` reaches its limit with unique values.
const TEMPLATES: usize = 4096;
/// One value in this many is null.
const NULL_EVERY: usize = 20;
/// The first whole number that a double cannot hold: 2^53 + 1.
const LARGE_ID: usize = 9_007_199_254_740_993;
/// Checked fields of each record.
const FIELDS: usize = 5;

/// How a record is filled besides its checked fields.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Shape {
    /// About 100 small numeric fields before and after the checked ones.
    Dense,
    /// Objects and arrays that nothing reads, nested several levels deep.
    Nested,
    /// Strings with escapes in the padding, and a checked text with an escape.
    Escaped,
    /// Padding of multi-byte characters.
    NonAscii,
    /// Unique 16 character text and numbers in the checked fields.
    Unique,
    /// Whole numbers in the checked fields: small ones, and ids beyond what a double holds.
    Whole,
}

/// Every shape, in the order they are measured.
pub(crate) const ALL: [Shape; 6] = [
    Shape::Dense,
    Shape::Nested,
    Shape::Escaped,
    Shape::NonAscii,
    Shape::Unique,
    Shape::Whole,
];

impl Shape {
    /// The name in the report.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Dense => "dense numeric",
            Self::Nested => "nested unread",
            Self::Escaped => "escaped strings",
            Self::NonAscii => "non-ASCII",
            Self::Unique => "unique values",
            Self::Whole => "whole numbers",
        }
    }

    /// The prepared records; record `n` is number `n` modulo their count.
    pub(crate) fn payloads(self) -> Vec<Vec<u8>> {
        (0..TEMPLATES).map(|n| self.record(n)).collect()
    }

    /// One record of about [`RECORD_BYTES`].
    ///
    /// # Arguments
    ///
    /// * `n` - the number of the template.
    fn record(self, n: usize) -> Vec<u8> {
        let fields: Vec<String> = (0..FIELDS).map(|field| self.pair(n, field)).collect();
        let (before, after) = self.filler(n, fields.iter().map(String::len).sum());
        format!(
            r#"{{"id":"order-{n:06}","payload":{{{before}{}{after}}}}}"#,
            fields.join(",")
        )
        .into_bytes()
    }

    /// A checked field with its value.
    ///
    /// # Arguments
    ///
    /// * `n` - the number of the template.
    /// * `field` - the number of the field, from 0.
    fn pair(self, n: usize, field: usize) -> String {
        let value = if (n + field * 3).is_multiple_of(NULL_EVERY) {
            "null".to_string()
        } else if holds_text(field) {
            match self {
                Self::Unique => letters(n * 2 + field),
                Self::Escaped => r#""stan\u0064ard""#.to_string(),
                _ => r#""standard""#.to_string(),
            }
        } else if matches!(self, Self::Unique) {
            format!("{}.{}", n % 1000, n / 1000)
        } else if matches!(self, Self::Whole) {
            let first = if field == 0 { 0 } else { LARGE_ID };
            (first + n % 500).to_string()
        } else {
            format!("{}.25", n % 500)
        };
        format!(r#""{}":{value}"#, field_name(field))
    }

    /// Text that goes before and after the checked fields, each with a comma at the end or
    /// the start, to bring the record to [`RECORD_BYTES`].
    ///
    /// # Arguments
    ///
    /// * `n` - the number of the template.
    /// * `fields_len` - bytes of the checked fields.
    fn filler(self, n: usize, fields_len: usize) -> (String, String) {
        let room = RECORD_BYTES.saturating_sub(fields_len + 64);
        match self {
            Self::Dense => {
                let small = |from: usize, count: usize| -> Vec<String> {
                    (from..from + count)
                        .map(|i| format!(r#""f{i:03}":{}"#, (n + i) % 10))
                        .collect()
                };
                let count = room / 9;
                let before = small(0, count / 2).join(",");
                let after = small(count / 2, count / 2).join(",");
                (format!("{before},"), format!(",{after}"))
            }
            Self::Nested => {
                let unit = r#"{"a":{"b":[1,2,{"c":"x","d":[true,null,{"e":3}]}],"f":"text"}}"#;
                let items = vec![unit; room / (unit.len() + 1)].join(",");
                (format!(r#""meta":[{items}],"#), String::new())
            }
            Self::Escaped => {
                let unit = r#""say \"hi\" \\ \n \u00e9 caf\u00e9""#;
                let items = vec![unit; room / (unit.len() + 1)].join(",");
                (format!(r#""pad":[{items}],"#), String::new())
            }
            Self::NonAscii => {
                let pad = "é漢字ж".repeat(room / 11);
                (format!(r#""pad":"{pad}","#), String::new())
            }
            Self::Unique | Self::Whole => {
                let pad = "x".repeat(room);
                (format!(r#""pad":"{pad}","#), String::new())
            }
        }
    }
}

/// A quoted text of 16 lowercase letters that is different for every `n`.
///
/// # Arguments
///
/// * `n` - the number the letters spell, in base 26.
fn letters(mut n: usize) -> String {
    let mut text = [b'a'; 16];
    for byte in text.iter_mut().rev() {
        *byte = b'a' + u8::try_from(n % 26).unwrap_or(0);
        n /= 26;
    }
    format!(r#""{}""#, String::from_utf8_lossy(&text))
}

#[cfg(test)]
mod tests {
    use super::{ALL, RECORD_BYTES};

    #[test]
    fn every_shape_is_valid_json_of_about_the_reference_size() {
        for shape in ALL {
            for payload in shape.payloads().iter().take(60) {
                let record: serde_json::Value = serde_json::from_slice(payload)
                    .unwrap_or_else(|e| panic!("{}: {e}", shape.name()));
                assert!(
                    record["payload"]["amount"].is_number()
                        || record["payload"]["amount"].is_null()
                );
                assert!(
                    payload.len().abs_diff(RECORD_BYTES) < RECORD_BYTES / 4,
                    "{}: {} bytes",
                    shape.name(),
                    payload.len()
                );
            }
        }
    }
}
