// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Memory held does not pass what the memory budget is worked out from: the built-in checks and
//! the processor are given full windows, and what they hold then is measured with the allocator
//! and compared with the bound they give. A change that makes a record cost more memory than the
//! bound allows fails here.
//!
//! This file has one test and no other: the counters of the allocator are those of the whole
//! process, so a test running at the same time would add its allocations to the count.

use std::{alloc::System, env, fs, path::Path};

use dqstream_processor::{
    CheckSpec, Processor, RecordCheckSpec, RecordSpec, TargetSpec, ViolationSettings, WindowLimits,
};
use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{
    MAX_RECORD_FIELDS, Observation, Provider, Record, RecordHandler, RecordObservation, Registry,
    Settings, Value,
};
use serde_json::{Value as Json, json};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// Bytes allocated since the region was made and not freed.
fn held(region: &Region<'_, System>) -> usize {
    let change = region.change();
    change
        .bytes_allocated
        .saturating_sub(change.bytes_deallocated)
}

fn registry() -> Registry {
    let mut registry = Registry::default();
    StandardProvider
        .register(&mut registry)
        .expect("the providers register");
    registry
}

/// Every built-in check, with settings that make it hold the most.
fn checks(baseline: &Path) -> Vec<(&'static str, Json)> {
    vec![
        ("null_ratio", json!({ "max_null_ratio": 0.5 })),
        (
            "value_type",
            json!({ "expected": ["text"], "max_violation_ratio": 0.5 }),
        ),
        (
            "numeric_statistics",
            json!({ "minimum_lower": 0.0, "mean_upper": 10.0 }),
        ),
        (
            "text_pattern",
            json!({ "pattern": r"order-\w+", "max_invalid_ratio": 0.5 }),
        ),
        ("duplicate_ratio", json!({ "max_duplicate_ratio": 0.5 })),
        (
            "duplicate_ratio",
            json!({ "max_duplicate_ratio": 0.5, "max_distinct_values": 1000 }),
        ),
        (
            "psi_drift",
            json!({ "baseline": baseline, "baseline_field": "amount", "max_psi": 0.2 }),
        ),
    ]
}

/// A full window of values that all differ, given to every built-in check.
fn checks_hold_no_more_than_they_say(registry: &Registry, baseline: &Path) {
    let texts: Vec<String> = (0..100_000).map(|n| format!("order-{n:06}")).collect();
    for (kind, settings) in checks(baseline) {
        let settings = Settings::new(settings);
        // Reads the baseline, which instances share, before anything is counted.
        drop(registry.create_check(kind, &settings).expect("a check"));
        for records in [1, 1000, 100_000] {
            let region = Region::new(GLOBAL);
            let mut check = registry.create_check(kind, &settings).expect("a check");
            for (position, text) in (0..).zip(&texts[..records]) {
                let value = if kind == "text_pattern" || position % 2 == 0 {
                    Value::Text(text)
                } else {
                    Value::Integer(i128::try_from(position).expect("small"))
                };
                check.observe(Observation::new(position, value));
            }
            let held = held(&region);
            assert!(held > 0, "the allocator of this test does not count");
            let bound = check
                .memory_bound(records as u64)
                .unwrap_or_else(|| panic!("{kind} does not say what it holds"));
            assert!(
                held <= bound,
                "{kind} holds {held} bytes after {records} records, more than the {bound} it says"
            );
        }
    }
}

/// Rules with small and with large expressions.
fn rules_hold_no_more_than_they_say(registry: &Registry) {
    let short = "amount > 0".to_string();
    let long = format!(
        "{short}{} && currency in ['EUR', 'USD', \"TRY\", '{}'] && !(abs(-amount) + 1 < 0)",
        " && (has(currency) || amount == 1.5)".repeat(80),
        "x".repeat(200)
    );
    for expect in [short, long] {
        for when in [None, Some(expect.clone())] {
            let settings = json!({ "when": when, "expect": expect, "max_violation_ratio": 0.5 });
            let settings = Settings::new(settings);
            let region = Region::new(GLOBAL);
            let mut check = registry
                .create_record_check("rule", &settings, &["amount", "currency"])
                .expect("a rule");
            for position in 0..1000 {
                let values = [Value::Integer(1), Value::Text("EUR")];
                check.observe(RecordObservation::new(position, &values));
            }
            let held = held(&region);
            let bound = check.memory_bound(1000).expect("a bound");
            assert!(held > 0 && held <= bound, "a rule holds {held} of {bound}");
        }
    }
}

/// The check of unreadable records, which keeps nothing but two numbers.
fn the_share_of_unreadable_records_takes_no_more_than_it_says(registry: &Registry) {
    let settings = Settings::new(json!({ "max_unreadable_ratio": 0.5 }));
    let region = Region::new(GLOBAL);
    let mut check = registry
        .create_record_check("unreadable_ratio", &settings, &[])
        .expect("the check");
    for position in 0..1000 {
        check.unreadable(position);
    }
    let held = held(&region);
    let bound = check.memory_bound(1000).expect("a bound");
    assert!(held > 0 && held <= bound, "it holds {held} of {bound}");
}

/// Rules over as many fields as a record can have, whose results say something about each.
fn records_stay_within_the_estimate(registry: &'static Registry) {
    let fields: Vec<_> = (0..MAX_RECORD_FIELDS)
        .map(|n| (format!("field_{n}"), format!("$.field_{n}")))
        .collect();
    let names: Vec<String> = fields.iter().map(|(name, _)| name.clone()).collect();
    let checks = || {
        ["one", "two"].map(|name| {
            let names = names.clone();
            RecordCheckSpec {
                name: name.into(),
                kind: "rule".into(),
                violations: ViolationSettings {
                    max_records: 100,
                    include_values: false,
                },
                alert_after: None,
                build: Box::new(move || {
                    let names: Vec<&str> = names.iter().map(String::as_str).collect();
                    let settings = json!({ "expect": "field_1 > 0", "max_violation_ratio": 0 });
                    registry.create_record_check("rule", &Settings::new(settings), &names)
                }),
            }
        })
    };
    let payloads: Vec<String> = (0..1000).map(payload).collect();
    for window in [1, 1000] {
        let limits = WindowLimits {
            records: Some(window),
            ..WindowLimits::default()
        };
        let record = RecordSpec {
            name: "all".into(),
            fields: fields.clone(),
            checks: checks().into(),
        };
        let mut processor =
            Processor::with_records("memory", "orders", limits, vec![], vec![record])
                .expect("valid");
        let footprint = processor.footprint(1000).expect("the checks build");

        let region = Region::new(GLOBAL);
        feed(&mut processor, 0, 0, &payloads);
        let closed = processor.take_closed();

        assert_eq!(closed.len() as u64, 1000 / window);
        assert_within(
            "records with many fields",
            held(&region),
            footprint.open_windows(1) + footprint.results(1),
        );
    }
}

/// Compares fields where as many as possible are listed, missing, unexpected and named, both in an
/// open window and in results.
fn compared_fields_stay_within_the_estimate(registry: &'static Registry) {
    let required: Vec<String> = (0..1000).map(|n| format!("field_{n}")).collect();
    let settings = json!({
        "object": "$", "required": required, "max_violation_ratio": 0, "max_names": 100,
    });
    let payloads: Vec<String> = (0..1000)
        .map(|n| {
            let fields: Vec<String> = (0..30)
                .map(|i| format!("\"{:0>100}\":1", (n * 30 + i) % 120))
                .collect();
            format!("{{{}}}", fields.join(","))
        })
        .collect();
    for window in [4, 1001] {
        let settings = settings.clone();
        let record = RecordSpec {
            name: "all".into(),
            fields: vec![],
            checks: vec![RecordCheckSpec {
                name: "fields".into(),
                kind: "schema_drift".into(),
                violations: ViolationSettings::default(),
                alert_after: None,
                build: Box::new(move || {
                    let settings = Settings::new(settings.clone());
                    registry.create_record_check("schema_drift", &settings, &[])
                }),
            }],
        };
        let limits = WindowLimits {
            records: Some(window),
            ..WindowLimits::default()
        };
        let mut processor =
            Processor::with_records("memory", "orders", limits, vec![], vec![record])
                .expect("valid");
        let footprint = processor.footprint(1000).expect("the checks build");
        // The map of lanes has room for several from the first one on, which is not what is measured.
        feed(&mut processor, 1, 0, &payloads[..1]);

        let region = Region::new(GLOBAL);
        feed(&mut processor, 0, 0, &payloads);
        let closed = processor.take_closed();

        assert_eq!(closed.len() as u64, 1000 / window);
        let results = if closed.is_empty() {
            0
        } else {
            footprint.results(1)
        };
        assert_within(
            "compared fields",
            held(&region),
            footprint.open_windows(1) + results,
        );
    }
}

/// Checks on each of three fields, every one listing records with their values: all four that
/// need no baseline, or without `text_pattern`, whose bound is so large that it would hide what
/// the rest holds.
fn processor(
    registry: &'static Registry,
    window_size: u64,
    alert_after: u32,
    with_patterns: bool,
) -> Processor {
    let listed = ViolationSettings {
        max_records: 100,
        include_values: true,
    };
    let targets = ["id", "note", "amount"]
        .iter()
        .map(|field| TargetSpec {
            field: (*field).into(),
            path: format!("$.{field}"),
            checks: [
                ("null_ratio", json!({ "max_null_ratio": 0.0 })),
                ("duplicate_ratio", json!({ "max_duplicate_ratio": 0.0 })),
                (
                    "text_pattern",
                    json!({ "pattern": "x+", "max_invalid_ratio": 0.0 }),
                ),
                ("numeric_statistics", json!({ "maximum_upper": 0.0 })),
            ]
            .into_iter()
            .filter(|(kind, _)| with_patterns || *kind != "text_pattern")
            .map(|(kind, settings)| CheckSpec {
                name: kind.into(),
                kind: kind.into(),
                violations: listed,
                alert_after: std::num::NonZeroU32::new(alert_after),
                build: Box::new(move || {
                    registry.create_check(kind, &Settings::new(settings.clone()))
                }),
            })
            .collect(),
        })
        .collect();
    let limits = WindowLimits {
        records: Some(window_size),
        ..WindowLimits::default()
    };
    Processor::new("memory", "orders", limits, targets).expect("a valid configuration")
}

/// A record that breaks the rules of its checks: a repeated id that is long, a note that is
/// null every other time, and an amount above the limit.
fn payload(n: usize) -> String {
    let note = if n.is_multiple_of(2) {
        "null".to_string()
    } else {
        format!("\"{n:0>200}\"")
    };
    format!(r#"{{"id":"{:0>200}","note":{note},"amount":{n}}}"#, n % 3)
}

/// Feeds `count` records of one lane, from `position` on.
fn feed(processor: &mut Processor, lane: u32, position: u128, payloads: &[String]) {
    for (position, payload) in (position..).zip(payloads) {
        let _ = processor.record(Record::new(lane, position, Some(payload.as_bytes())));
    }
    assert!(processor.take_failure().is_none());
}

fn assert_within(what: &str, held: usize, bound: u64) {
    assert!(
        held as u64 <= bound,
        "{what}: {held} bytes are held, more than the estimate of {bound}"
    );
}

/// Open windows of several lanes, and then their results.
fn open_windows_and_results_stay_within_the_estimate(registry: &'static Registry) {
    const LANES: u32 = 12;
    let payloads: Vec<String> = (0..1000).map(payload).collect();
    let mut processor = processor(registry, 1000, 0, false);
    let footprint = processor.footprint(10_000).expect("the checks build");
    assert_eq!(footprint.unknown_checks(), [] as [String; 0]);

    let region = Region::new(GLOBAL);
    for lane in 0..LANES {
        feed(&mut processor, lane, 0, &payloads[..999]);
    }
    assert_within(
        "open windows",
        held(&region),
        footprint.open_windows(LANES as usize),
    );

    for lane in 0..LANES {
        feed(&mut processor, lane, 999, &payloads[999..]);
    }
    let closed = processor.take_closed();
    assert_eq!(closed.len(), LANES as usize);
    assert_within(
        "windows and their results",
        held(&region),
        footprint.open_windows(LANES as usize) + footprint.results(LANES as usize),
    );
}

/// The most results one batch can complete: windows of one record.
fn small_windows_stay_within_the_estimate(registry: &'static Registry) {
    let payloads: Vec<String> = (0..10_000).map(payload).collect();
    let mut processor = processor(registry, 1, 0, true);
    let footprint = processor.footprint(10_000).expect("the checks build");

    let region = Region::new(GLOBAL);
    feed(&mut processor, 0, 0, &payloads);
    let closed = processor.take_closed();

    assert_eq!(closed.len(), 10_000);
    assert_within(
        "one batch of windows of one record",
        held(&region),
        footprint.open_windows(1) + footprint.results(1),
    );
}

/// The results with the most in their details: a drift check and every numeric limit broken.
fn large_results_stay_within_the_estimate(registry: &'static Registry, baseline: &Path) {
    let drift = json!({ "baseline": baseline, "baseline_field": "amount", "max_psi": 1e-9 });
    let limits = json!({
        "minimum_lower": 1e9, "maximum_upper": -1.0, "mean_upper": -1.0
    });
    let targets = ["amount", "note", "id"]
        .iter()
        .map(|field| TargetSpec {
            field: (*field).into(),
            path: "$.amount".into(),
            checks: [
                ("psi_drift", drift.clone()),
                ("numeric_statistics", limits.clone()),
            ]
            .into_iter()
            .map(|(kind, settings)| CheckSpec {
                name: kind.into(),
                kind: kind.into(),
                violations: ViolationSettings::default(),
                alert_after: std::num::NonZeroU32::new(1),
                build: Box::new(move || {
                    registry.create_check(kind, &Settings::new(settings.clone()))
                }),
            })
            .collect(),
        })
        .collect();
    let window = WindowLimits {
        records: Some(1),
        ..WindowLimits::default()
    };
    let mut processor = Processor::new("memory", "orders", window, targets).expect("valid");
    let footprint = processor.footprint(1000).expect("the checks build");
    let payloads: Vec<String> = (0..1000).map(payload).collect();

    let region = Region::new(GLOBAL);
    feed(&mut processor, 0, 0, &payloads);
    let closed = processor.take_closed();

    assert_eq!(closed.len(), 1000);
    assert_within(
        "results with details",
        held(&region),
        footprint.open_windows(1) + footprint.results(1),
    );
}

/// Alert counters that only grow, as when nothing can be committed, and the copy that is saved.
fn alert_counters_stay_within_the_estimate(registry: &'static Registry) {
    let payloads: Vec<String> = (0..1000).map(payload).collect();
    let mut processor = processor(registry, 1, 2, false);
    let footprint = processor.footprint(1000).expect("the checks build");

    let region = Region::new(GLOBAL);
    for batch in 0..20 {
        feed(&mut processor, 0, batch * 1000, &payloads);
        drop(processor.take_closed());
    }
    let saved = processor.alert_counters();
    let text = serde_json::to_vec(&saved).expect("JSON");

    assert_eq!(saved.len(), 9);
    assert_ne!(text, b"[]");
    assert_within("alert counters", held(&region), footprint.open_windows(1));
}

#[test]
fn memory_held_stays_within_what_the_budget_counts() {
    let directory = env::temp_dir().join(format!("dqstream-memory-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary folder");
    let baseline = directory.join("baseline.json");
    let content = json!({
        "schema_version": 1,
        "kind": "dqstream.baseline",
        "fields": {
            "amount": { "type": "numeric", "edges": [10, 20, 30], "counts": [25, 25, 25, 25] }
        }
    });
    fs::write(&baseline, content.to_string()).expect("the baseline");
    let registry: &'static Registry = Box::leak(Box::new(registry()));

    checks_hold_no_more_than_they_say(registry, &baseline);
    open_windows_and_results_stay_within_the_estimate(registry);
    small_windows_stay_within_the_estimate(registry);
    rules_hold_no_more_than_they_say(registry);
    the_share_of_unreadable_records_takes_no_more_than_it_says(registry);
    records_stay_within_the_estimate(registry);
    compared_fields_stay_within_the_estimate(registry);
    large_results_stay_within_the_estimate(registry, &baseline);
    alert_counters_stay_within_the_estimate(registry);

    fs::remove_dir_all(&directory).expect("the folder is removed");
}
