// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The records of the reference load.

/// Size of every record.
pub(crate) const RECORD_BYTES: usize = 1024;

/// The five fields that are checked, as `json_root` rules.
pub(crate) const FIELDS: [(&str, &str); 5] = [
    ("amount", "$.payload.amount"),
    ("price", "$.payload.price"),
    ("currency", "$.payload.currency"),
    ("segment", "$.payload.segment"),
    ("items", "$.payload.items"),
];

/// A thousand different records; one value in twenty is null. Some fields come after the
/// padding, so that the whole record has to be read.
pub(crate) fn sample() -> Vec<Vec<u8>> {
    (0..1000_u32)
        .map(|i| {
            let or_null = |salt: u32, value: String| {
                if (i + salt).is_multiple_of(20) {
                    "null".to_string()
                } else {
                    value
                }
            };
            let head = format!(
                r#"{{"id":"order-{i:06}","payload":{{"amount":{},"price":{},"pad":""#,
                or_null(0, format!("{}.25", i * 7)),
                or_null(3, format!("{}.5", i % 500)),
            );
            let tail = format!(
                r#"","currency":{},"segment":{},"items":{}}}}}"#,
                or_null(5, r#""EUR""#.to_string()),
                or_null(7, r#""standard""#.to_string()),
                or_null(11, (i % 20).to_string()),
            );
            let pad = "x".repeat(RECORD_BYTES - head.len() - tail.len());
            format!("{head}{pad}{tail}").into_bytes()
        })
        .collect()
}
