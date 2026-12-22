// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What has to hold for any payload that fields are extracted from. The `extraction` fuzz target
//! runs it, and so do the tests of `dqstream_processor`, so that it stays correct.
//!
//! The extractor must not panic, must read every payload that is JSON, and must then find what a
//! document tree of the payload holds. It may also read a payload that the tree refuses, since it
//! does not look closely into what no rule leads to.

use dqstream_processor::Extractor;
use dqstream_sdk::Value;
use serde_json::Value as Json;

/// The rules every payload is read with: some share their beginnings, and one key is not ASCII.
const RULES: [&str; 6] = ["$.a", "$.a.b", "$.a.b.c", "$.b", "$.payload.amount", "$.é"];

/// Extracts the fields of one payload and compares them with a document tree of it.
///
/// # Arguments
///
/// * `payload` - any bytes.
///
/// # Panics
///
/// Panics if the extractor does not do what is described above.
pub(crate) fn run(payload: &[u8]) {
    let mut extractor = Extractor::new(RULES).expect("rules that can be followed");
    let read = extractor.extract(payload);
    // One position beyond the rules, which has no value.
    let found: Vec<Value<'_>> = (0..=RULES.len())
        .map(|index| extractor.value(index, payload))
        .collect();

    let Ok(document) = serde_json::from_slice::<Json>(payload) else {
        return;
    };
    assert!(read, "valid JSON was not read");
    for (rule, found) in RULES.iter().zip(&found) {
        let held = rule
            .trim_start_matches("$.")
            .split('.')
            .try_fold(&document, |value, key| value.get(key));
        assert_eq!(*found, expected(held), "{rule}");
    }
    assert_eq!(found[RULES.len()], Value::Missing);
}

/// What the extractor should say about a value of the document tree.
///
/// # Arguments
///
/// * `held` - the value at a rule, `None` if the document has nothing there.
fn expected(held: Option<&Json>) -> Value<'_> {
    match held {
        None => Value::Missing,
        Some(Json::Null) => Value::Null,
        Some(Json::Bool(b)) => Value::Bool(*b),
        Some(Json::Number(n)) => n.as_i128().map_or_else(
            || Value::Number(n.as_f64().expect("a finite number")),
            Value::Integer,
        ),
        Some(Json::String(text)) => Value::Text(text),
        Some(Json::Array(_) | Json::Object(_)) => Value::Composite,
    }
}
