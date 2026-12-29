// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The built-in checks allocate nothing for each record: windows of 1,000 and of 4,000 records
//! make as many allocations in all. See `dqstream_sdk::conformance`, and `docs/writing-a-check.md`.
//!
//! This file has one test and no other: the counters of the allocator are those of the whole
//! process, so a test running at the same time would add its allocations to the count.

use std::alloc::System;

use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{
    Check, Error, ObjectKeys, Provider, RecordObservation, Registry, Settings, Status, Value,
    conformance::{
        CheckFixture, check_does_not_allocate_per_record, windows_do_not_allocate_per_record,
    },
};
use serde_json::json;
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// The most records of a window that the kit asks values for.
const MOST_RECORDS: u32 = 4_000;

/// What one record holds in the checked field, owned by the test so that it can be lent.
enum Field {
    Missing,
    Null,
    Number(f64),
    Text(String),
}

impl Field {
    fn lend(&self) -> Value<'_> {
        match self {
            Self::Missing => Value::Missing,
            Self::Null => Value::Null,
            Self::Number(number) => Value::Number(*number),
            Self::Text(text) => Value::Text(text),
        }
    }
}

/// A built-in check, made from its settings as the engine makes it, and the records to give it.
struct Standard {
    /// What the pipeline file calls the check.
    kind: &'static str,
    /// What the pipeline file says under `config`.
    settings: serde_json::Value,
    /// The field of each record of the largest window.
    fields: Vec<Field>,
}

impl Standard {
    /// A check, and the field of record number `n` for every `n` below [`MOST_RECORDS`].
    fn new(kind: &'static str, settings: serde_json::Value, field: fn(u32) -> Field) -> Self {
        Self {
            kind,
            settings,
            fields: (0..MOST_RECORDS).map(field).collect(),
        }
    }
}

impl CheckFixture for Standard {
    fn check(&self) -> Result<Box<dyn Check>, Error> {
        let mut registry = Registry::default();
        StandardProvider.register(&mut registry)?;
        registry.create_check(self.kind, &Settings::new(self.settings.clone()))
    }

    fn values(&self, count: usize) -> Vec<Value<'_>> {
        self.fields[..count].iter().map(Field::lend).collect()
    }
}

/// An amount that is a number, and sometimes null or missing: 3 in 100 records.
fn amount(n: u32) -> Field {
    match n {
        _ if n % 50 == 7 => Field::Null,
        _ if n % 100 == 33 => Field::Missing,
        _ => Field::Number(f64::from(n % 500) + 0.25),
    }
}

/// An identifier of 36 characters that is different in every record, except that one record in
/// 200 repeats an earlier one, and a few are null.
fn identifier(n: u32) -> Field {
    // The multiplier is odd, so that the first part differs for every `n`.
    let unique = |n: u32| {
        format!(
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            n.wrapping_mul(0x9E37_79B9),
            n & 0xFFFF,
            0x4000 | (n >> 16),
            0x8000 | (n & 0x3FFF),
            u64::from(n) * 0x1_2345_6789
        )
    };
    match n {
        _ if n % 100 == 50 => Field::Null,
        _ if n % 200 == 199 => Field::Text(unique(n - 100)),
        _ => Field::Text(unique(n)),
    }
}

/// An order code such as `QB-004217`; one in 100 is not, and some records have no text.
fn order_code(n: u32) -> Field {
    let letter = |shift: u32| char::from(b'A' + u8::try_from((n + shift) % 26).expect("below 26"));
    match n {
        _ if n % 100 == 17 => Field::Text("ab-12".into()),
        _ if n % 40 == 5 => Field::Null,
        _ if n % 70 == 9 => Field::Missing,
        _ if n % 90 == 11 => Field::Number(12.5),
        _ => Field::Text(format!("{}{}-{n:06}", letter(0), letter(7))),
    }
}

/// A rule that uses every part of the language, on an amount and an order code.
fn a_rule_has_no_allocation_per_record() {
    let mut registry = Registry::default();
    StandardProvider
        .register(&mut registry)
        .expect("free kinds");
    let settings = Settings::new(json!({
        "when": "has(amount) && code != 'QB-000017'",
        "expect": "abs(amount - 250) * 2 / 2 <= 251 && (size(code) == 9 || code in ['ab-12', 'x'])",
        "max_violation_ratio": 0.1,
    }));
    windows_do_not_allocate_per_record(GLOBAL, "rule", 0, |records| {
        let mut check = registry
            .create_record_check("rule", &settings, &["amount", "code"])
            .expect("a rule");
        let fields: Vec<_> = (0..u32::try_from(records).expect("small"))
            .map(|n| (amount(n), order_code(n)))
            .collect();
        move || {
            for (position, (amount, code)) in (0..).zip(&fields) {
                let values = [amount.lend(), code.lend()];
                check.observe(RecordObservation::new(position, &values));
            }
            assert_eq!(check.finish().status, Status::Passed);
        }
    });
}

/// Records that could be read and others that could not, a third of them.
fn the_share_of_unreadable_records_has_no_allocation_per_record() {
    let mut registry = Registry::default();
    StandardProvider
        .register(&mut registry)
        .expect("free kinds");
    let settings = Settings::new(json!({ "max_unreadable_ratio": 0.4 }));
    windows_do_not_allocate_per_record(GLOBAL, "unreadable_ratio", 0, |records| {
        let mut check = registry
            .create_record_check("unreadable_ratio", &settings, &[])
            .expect("the check");
        move || {
            for position in 0..records as u128 {
                if position % 3 == 0 {
                    check.unreadable(position);
                } else {
                    check.observe(RecordObservation::new(position, &[]));
                }
            }
            assert_eq!(check.finish().status, Status::Passed);
        }
    });
}

/// Records with a missing field and with unexpected ones, more of them than are kept.
fn comparing_fields_has_no_allocation_per_record() {
    let mut registry = Registry::default();
    StandardProvider
        .register(&mut registry)
        .expect("free kinds");
    let settings = Settings::new(json!({
        "object": "$", "required": ["id", "amount"], "max_violation_ratio": 1, "max_names": 5,
    }));
    windows_do_not_allocate_per_record(GLOBAL, "schema_drift", 0, |records| {
        let mut check = registry
            .create_record_check("schema_drift", &settings, &[])
            .expect("the check");
        let names: Vec<String> = (0..records).map(|n| format!("field_{n}")).collect();
        move || {
            for (position, name) in (0..).zip(&names) {
                let mut observation = RecordObservation::new(position, &[]);
                let (seen, names) = ([0b01], ["total_amount", name.as_str()]);
                observation.object = Some(ObjectKeys::new(true, &seen, 2, &names));
                check.observe(observation);
            }
            assert_eq!(check.finish().status, Status::Passed);
        }
    });
}

#[test]
fn built_in_checks_have_no_allocation_per_record() {
    a_rule_has_no_allocation_per_record();
    the_share_of_unreadable_records_has_no_allocation_per_record();
    comparing_fields_has_no_allocation_per_record();
    // One call for each check, so that a failure names the line of the check that allocates.
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new("null_ratio", json!({ "max_null_ratio": 0.05 }), amount),
    );
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new(
            "duplicate_ratio",
            json!({ "max_duplicate_ratio": 0.05 }),
            identifier,
        ),
    );
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new(
            "text_pattern",
            json!({
                "pattern": "[A-Z]{2}-[0-9]{6}",
                "min_length": 9,
                "max_length": 9,
                "max_invalid_ratio": 0.05,
            }),
            order_code,
        ),
    );
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new(
            "numeric_statistics",
            json!({
                "minimum_lower": 0.0,
                "maximum_upper": 1000.0,
                "mean_lower": 100.0,
                "mean_upper": 400.0,
                "standard_deviation_upper": 300.0,
            }),
            amount,
        ),
    );
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new(
            "value_type",
            json!({ "expected": ["text"], "max_violation_ratio": 0.05 }),
            order_code,
        ),
    );
    let baseline = std::env::temp_dir().join(format!(
        "dqstream-allocation-baseline-{}.json",
        std::process::id()
    ));
    std::fs::write(
        &baseline,
        r#"{ "schema_version": 1, "kind": "dqstream.baseline", "fields": { "amount":
            { "type": "numeric", "edges": [50, 100, 200, 400], "counts": [10, 10, 20, 40, 20] } } }"#,
    )
    .expect("the baseline is written");
    check_does_not_allocate_per_record(
        GLOBAL,
        &Standard::new(
            "psi_drift",
            json!({
                "baseline": baseline,
                "baseline_field": "amount",
                "max_psi": 0.1,
                "min_samples": 30,
            }),
            amount,
        ),
    );
    std::fs::remove_file(&baseline).expect("the baseline is removed");
}
