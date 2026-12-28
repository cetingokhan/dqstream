// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The processor, from the bytes of a record to the results of a window, allocates nothing for
//! each record, except for the kinds of record that `CASES` lists with the reason. Windows of
//! 1,000 and of 4,000 records make as many allocations in all. See `dqstream_sdk::conformance`.
//!
//! This file has one test and no other: the counters of the allocator are those of the whole
//! process, so a test running at the same time would add its allocations to the count.

use std::{alloc::System, sync::LazyLock};

use dqstream_processor::{
    CheckSpec, Processor, RecordCheckSpec, RecordSpec, TargetSpec, ViolationSettings, WindowLimits,
};
use dqstream_sdk::{
    Check, Flow, ObjectRequest, Observation, Outcome, Record, RecordCheck, RecordHandler,
    RecordObservation, RecordVerdict, Severity, Status, Value,
    conformance::windows_do_not_allocate_per_record,
};
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// The fields that every case reads, with the rule that finds each.
const RULES: [(&str, &str); 3] = [
    ("id", "$.id"),
    ("amount", "$.payload.amount"),
    ("currency", "$.payload.currency"),
];

/// The time of the first record, in milliseconds since the Unix epoch.
const START_MS: i64 = 1_700_000_000_000;

/// A check that counts what it sees. A value that is missing, null or `XXX` breaks its rule.
#[derive(Default)]
struct Tally(u32);

impl Check for Tally {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        self.0 += 1;
        match observation.value {
            Value::Missing | Value::Null | Value::Text("XXX") => RecordVerdict::Violation,
            _ => RecordVerdict::Pass,
        }
    }

    fn finish(&mut self) -> Outcome {
        Outcome {
            status: Status::Passed,
            severity: Severity::Info,
            observed: Some(f64::from(std::mem::take(&mut self.0))),
            threshold: None,
            message: "counted".into(),
            details: serde_json::Map::new(),
        }
    }
}

/// The keys that are looked for in the payload.
static NAMES: LazyLock<Vec<String>> = LazyLock::new(|| vec!["amount".into(), "currency".into()]);

/// The same for all the fields of [`RULES`] at once, and the keys of the payload.
impl RecordCheck for Tally {
    fn object(&self) -> Option<ObjectRequest<'_>> {
        Some(ObjectRequest::new("$.payload", &NAMES, true))
    }

    fn observe(&mut self, observation: RecordObservation<'_>) -> RecordVerdict {
        assert_eq!(observation.values.len(), RULES.len());
        let keys = observation.object.expect("the keys of the payload");
        assert!(keys.present && keys.seen[0] & 1 == 1);
        assert_eq!(keys.unexpected as usize, keys.names.len());
        self.0 += 1;
        if observation.values.contains(&Value::Null) {
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    fn finish(&mut self) -> Outcome {
        Check::finish(self)
    }
}

/// A processor that closes a window after `records` records of one lane, and checks the fields
/// of `RULES`, one by one and together. Each result lists the first 10 records that break the rule, with their values.
fn processor(records: usize) -> Processor {
    let listed = ViolationSettings {
        max_records: 10,
        include_values: true,
    };
    let targets = RULES
        .iter()
        .map(|(field, path)| TargetSpec {
            field: (*field).into(),
            path: (*path).into(),
            checks: vec![CheckSpec {
                name: "tally".into(),
                kind: "tally".into(),
                violations: listed,
                alert_after: None,
                build: Box::new(|| Ok(Box::new(Tally::default()))),
            }],
        })
        .collect();
    let limits = WindowLimits {
        records: Some(u64::try_from(records).expect("a small window")),
        ..WindowLimits::default()
    };
    let record = RecordSpec {
        name: "record".into(),
        fields: RULES
            .map(|(field, path)| (field.into(), path.into()))
            .into(),
        checks: vec![RecordCheckSpec {
            name: "tally".into(),
            kind: "tally".into(),
            violations: ViolationSettings {
                include_values: false,
                ..listed
            },
            alert_after: None,
            build: Box::new(|| Ok(Box::new(Tally::default()))),
        }],
    };
    Processor::with_records("allocation", "orders", limits, targets, vec![record])
        .expect("a valid configuration")
}

/// An order. `outside` is written among the fields of the record, and `inside` among those of
/// its payload, each as `"name":value,` or nothing. About 3 records in 100 have an amount that
/// is null, a currency that is missing or one that breaks the rule.
fn order(n: usize, outside: &str, inside: &str) -> String {
    let amount = if n % 50 == 7 {
        "null".to_string()
    } else {
        format!("{}.25", n % 500)
    };
    let currency = match n {
        _ if n % 100 == 33 => "",
        _ if n % 60 == 11 => r#","currency":"XXX""#,
        _ => r#","currency":"EUR""#,
    };
    format!(r#"{{"id":"order-{n:06}",{outside}"payload":{{{inside}"amount":{amount}{currency}}}}}"#)
}

/// A kind of record, and what handling one of its records costs.
struct Case {
    /// What the records are like.
    name: &'static str,
    /// Record number `n` of the case, as JSON text.
    record: fn(usize) -> String,
    /// How many allocations a record costs, as measured; 0 for none. A number above 0 is an
    /// exception to the rule that nothing is allocated for each record, and its reason is with
    /// the case. The number is exact, so a fix that lowers it fails the test until it is lowered.
    allocations_per_record: usize,
}

/// What the processor allocates for a record, by the kind of record.
///
/// The exceptions all come from `serde_json`, which reads the fields. `Extractor::extract` makes a
/// new `Deserializer` for every record, with a buffer that starts empty. The buffer is allocated
/// when something needs it, and freed with the `Deserializer`, so it is allocated again for the
/// next record. Measured with `serde_json` 1.0.157 in `Cargo.lock`: a change that fixes one of
/// these lowers its number here.
const CASES: [Case; 6] = [
    Case {
        name: "flat records, some with a null, a missing field or a value that breaks the rule",
        record: |n| {
            order(
                n,
                r#""customer":"c-4711","paid":true,"discount":null,"tags":["a","b"],"#,
                r#""quantity":3,"#,
            )
        },
        allocations_per_record: 0,
    },
    // The buffer holds the open containers of a value that is skipped, from the second level on.
    // A value one level deep, such as the list of tags above, costs nothing.
    Case {
        name: "an object nested two levels deep, which no rule reads",
        record: |n| order(n, r#""meta":{"source":{"region":"eu"}},"#, ""),
        allocations_per_record: 1,
    },
    // The same buffer: the list is the first level and each object in it the second.
    Case {
        name: "a list of objects, which no rule reads",
        record: |n| {
            order(
                n,
                r#""items":[{"sku":"a1","quantity":1},{"sku":"b2","quantity":2}],"#,
                "",
            )
        },
        allocations_per_record: 1,
    },
    // The buffer holds the text of a string that has an escape. 8 bytes hold this short one; a
    // longer text makes the buffer grow, and each growth counts: 30 characters cost 3.
    Case {
        name: "a string with an escape, which a rule reads",
        record: |n| {
            format!(
                r#"{{"id":"order-{n:06}","payload":{{"amount":{}.25,"currency":"O\u0027B"}}}}"#,
                n % 500
            )
        },
        allocations_per_record: 1,
    },
    // The buffer holds the key, too, when it has an escape.
    Case {
        name: "a key with an escape",
        record: |n| order(n, r#""cust\u006fmer":"c-4711","#, ""),
        allocations_per_record: 1,
    },
    // The error of `serde_json` is a box of 40 bytes, made again in each object or list that the
    // reading was in when it failed: this record is cut off in `payload`, inside two. The
    // record is counted as unreadable, and a healthy stream has few of them.
    Case {
        name: "records that are not JSON",
        record: |n| format!(r#"{{"id":"order-{n:06}","payload":{{"amount":"#),
        allocations_per_record: 3,
    },
];

#[test]
fn the_processor_has_no_allocation_per_record_except_where_noted() {
    for case in &CASES {
        windows_do_not_allocate_per_record(
            GLOBAL,
            case.name,
            case.allocations_per_record,
            |records| {
                let mut processor = processor(records);
                let payloads: Vec<String> = (0..records).map(case.record).collect();
                let mut position = 0_u128;
                move || {
                    for payload in &payloads {
                        let time = START_MS + i64::try_from(position).expect("small");
                        let record = Record::new(0, position, Some(payload.as_bytes()))
                            .with_timestamp_ms(Some(time));
                        assert_eq!(processor.record(record), Flow::Continue, "{}", case.name);
                        position += 1;
                    }
                    // The window closed by itself, with every record in it and none refused.
                    let closed = processor.take_closed();
                    assert_eq!(closed.len(), 1, "{}: one window", case.name);
                    assert_eq!(
                        usize::try_from(closed[0].record_count).expect("small"),
                        records,
                        "{}: records in the window",
                        case.name
                    );
                    assert!(processor.take_failure().is_none(), "{}", case.name);
                }
            },
        );
    }
}
