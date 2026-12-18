// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Properties of field extraction, checked with the harness of the `extraction` fuzz target.

use std::{fs, path::Path};

use dqstream_processor::Extractor;
use proptest::{collection::vec, prelude::*, sample::select};

#[path = "../../../fuzz/harness/extraction.rs"]
mod harness;

/// Object keys as written in JSON: those of the rules, some of them escaped, and others.
const KEYS: [&str; 10] = [
    r#""a""#,
    r#""a""#,
    r#""b""#,
    r#""c""#,
    r#""payload""#,
    r#""amount""#,
    r#""é""#,
    r#""é""#,
    r#""a.b""#,
    r#""""#,
];

/// An object, as text. A key can appear more than once, which a document tree cannot write.
fn object(value: impl Strategy<Value = String>) -> impl Strategy<Value = String> {
    vec((select(&KEYS[..]), value), 0..6).prop_map(|entries| {
        let entries: Vec<String> = entries
            .iter()
            .map(|(key, value)| format!("{key}:{value}"))
            .collect();
        format!("{{{}}}", entries.join(","))
    })
}

/// Any JSON value, as text.
fn value() -> impl Strategy<Value = String> {
    let scalar = prop_oneof![
        Just("null".to_string()),
        any::<bool>().prop_map(|b| b.to_string()),
        any::<i64>().prop_map(|n| n.to_string()),
        any::<u64>().prop_map(|n| n.to_string()),
        (prop::num::f64::NORMAL | prop::num::f64::ZERO | prop::num::f64::SUBNORMAL)
            .prop_map(|n| serde_json::to_string(&n).expect("a finite number")),
        any::<String>().prop_map(|s| serde_json::to_string(&s).expect("a string")),
    ];
    scalar.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..4).prop_map(|items| format!("[{}]", items.join(","))),
            object(inner),
        ]
    })
}

proptest! {
    #[test]
    fn finds_what_a_document_tree_holds(document in object(value())) {
        harness::run(document.as_bytes());
    }

    #[test]
    fn reads_no_record_that_was_cut_short(document in object(value()), at in any::<prop::sample::Index>()) {
        // Every cut leaves the outermost object open.
        let cut = &document.as_bytes()[..at.index(document.len())];
        let mut extractor = Extractor::new(["$.a.b", "$.payload"]).expect("valid rules");
        prop_assert!(!extractor.extract(cut));
        harness::run(cut);
    }

    #[test]
    fn keeps_nothing_of_the_records_before(documents in vec(object(value()), 2..5)) {
        let rules = ["$.a", "$.a.b", "$.b", "$.payload.amount"];
        let mut reused = Extractor::new(rules).expect("valid rules");
        for document in &documents {
            let mut fresh = Extractor::new(rules).expect("valid rules");
            let payload = document.as_bytes();
            prop_assert_eq!(reused.extract(payload), fresh.extract(payload));
            for index in 0..rules.len() {
                prop_assert_eq!(reused.value(index, payload), fresh.value(index, payload));
            }
        }
    }

    #[test]
    fn takes_any_bytes(payload in vec(any::<u8>(), 0..256)) {
        harness::run(&payload);
    }

    /// Bytes that look like JSON get further into the parser than random ones.
    #[test]
    fn takes_damaged_documents(
        document in object(value()),
        damage in vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
    ) {
        let mut payload = document.into_bytes();
        for (at, byte) in damage {
            let at = at.index(payload.len());
            payload[at] = byte;
        }
        harness::run(&payload);
    }
}

#[test]
fn holds_for_the_seeds_of_the_fuzz_target() {
    let seeds = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/seeds/extraction");
    let mut count = 0;
    for entry in fs::read_dir(seeds).expect("the seeds") {
        let path = entry.expect("a folder entry").path();
        harness::run(&fs::read(&path).expect("a seed"));
        count += 1;
    }
    assert!(count > 0);
}
