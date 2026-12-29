// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What has to hold for any payload that fields are extracted from. The `extraction` fuzz target
//! runs it, and so do the tests of `dqstream_processor`, so that it stays correct.
//!
//! The extractor must not panic, must read every payload that is JSON, and must then find what a
//! document tree of the payload holds. It may also read a payload that the tree refuses, since it
//! does not look closely into what no rule leads to.
//!
//! Comparing the keys of objects must not change any of that, whatever the lists say, and must
//! find the keys that the document tree has.

use std::collections::BTreeSet;

use dqstream_processor::Extractor;
use dqstream_sdk::{ObjectRequest, Value};
use serde_json::Value as Json;

/// The rules every payload is read with: some share their beginnings, and one key is not ASCII.
const RULES: [&str; 7] = [
    "$.a",
    "$.a.b",
    "$.a.b.c",
    "$.b",
    "$.payload.amount",
    "$.é",
    "$.c.d",
];

/// The objects whose keys are compared, and the names listed for them. Some names are also in a
/// rule, some are not, and one of the objects is inside another. A rule leads into each of them:
/// comparing keys reads them, so without such a rule a key that is not UTF-8 would make a
/// difference.
const OBJECTS: [(&str, &[&str]); 4] = [
    ("$", &["payload", "a", "c"]),
    ("$.a", &["é", "b"]),
    ("$.payload", &["amount", "a.b", ""]),
    ("$.c", &[]),
];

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

    let names: Vec<Vec<String>> = OBJECTS
        .iter()
        .map(|(_, names)| names.iter().map(ToString::to_string).collect())
        .collect();
    let requests: Vec<ObjectRequest<'_>> = OBJECTS
        .iter()
        .zip(&names)
        .map(|((path, _), names)| ObjectRequest::new(path, names, true))
        .collect();
    let mut comparing = Extractor::with_objects(RULES, &requests).expect("objects");
    // Twice, since the second time the order of the keys is known.
    for _ in 0..2 {
        assert_eq!(comparing.extract(payload), read);
        // A record that is not read is not looked at, so what was found until then is free.
        if read {
            for (index, found) in found.iter().enumerate() {
                assert_eq!(comparing.value(index, payload), *found);
            }
        }
    }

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
    for index in 0..OBJECTS.len() {
        compare_keys(&comparing, index, payload, &document);
    }
}

/// Compares what was found of one of [`OBJECTS`] with the document tree.
///
/// # Arguments
///
/// * `extractor` - has read the payload.
/// * `index` - which of the objects.
/// * `payload` - the bytes that were read.
/// * `document` - the tree of them.
fn compare_keys(extractor: &Extractor, index: usize, payload: &[u8], document: &Json) {
    let (path, names) = OBJECTS[index];
    let held = path
        .split('.')
        .skip(1)
        .try_fold(document, |value, key| value.get(key))
        .and_then(Json::as_object);
    let others: BTreeSet<&str> = held
        .into_iter()
        .flat_map(serde_json::Map::keys)
        .map(String::as_str)
        .filter(|key| !names.contains(key))
        .collect();
    let looked = extractor.object(index, payload, |keys| {
        assert_eq!(keys.present, held.is_some(), "{path}");
        for (bit, name) in names.iter().enumerate() {
            let has = held.is_some_and(|object| object.contains_key(*name));
            assert_eq!(keys.seen[0] >> bit & 1 == 1, has, "{path} {name}");
        }
        assert_eq!(keys.unexpected > 0, !others.is_empty(), "{path}");
        let found: BTreeSet<&str> = keys.names.iter().copied().collect();
        if keys.unexpected as usize == keys.names.len() {
            assert_eq!(found, others, "{path}");
        } else {
            assert!(found.is_subset(&others), "{path}");
        }
    });
    assert!(looked.is_some(), "{path}");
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
