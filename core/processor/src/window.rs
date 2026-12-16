// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Count windows per lane.

use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
};

use dqstream_sdk::{
    Check, CheckId, CheckResult, CloseReason, Error, RESULT_SCHEMA_VERSION, Record, RecordHandler,
    Records, Value, Window,
};
use sha2::{Digest, Sha256};

use crate::Extractor;

/// Makes a fresh instance of a check; each lane needs its own.
pub type CheckBuilder = Box<dyn Fn() -> Result<Box<dyn Check>, Error> + Send>;

/// One configured check of a field.
pub struct CheckSpec {
    /// Unique per field.
    pub name: String,
    pub kind: String,
    pub build: CheckBuilder,
}

impl fmt::Debug for CheckSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckSpec")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

/// One configured field and its checks.
#[derive(Debug)]
pub struct TargetSpec {
    pub field: String,
    /// A `json_root` rule such as `$.payload.amount`.
    pub path: String,
    pub checks: Vec<CheckSpec>,
}

/// A window that is complete and whose results are waiting to be published.
#[derive(Debug, Clone, PartialEq)]
pub struct ClosedWindow {
    pub lane: u32,
    /// The position that may be committed once the results are stored.
    pub last_position: u128,
    pub record_count: u64,
    pub results: Vec<CheckResult>,
}

/// What could not be read as a plain value of one field, in one window.
#[derive(Debug, Clone, Copy, Default)]
struct FieldCounts {
    missing: u64,
    null: u64,
    /// An object or an array where a value was expected.
    composite: u64,
}

impl FieldCounts {
    fn add(&mut self, value: Value<'_>) {
        match value {
            Value::Missing => self.missing += 1,
            Value::Null => self.null += 1,
            Value::Composite => self.composite += 1,
            _ => {}
        }
    }
}

/// The open window of one lane.
struct Lane {
    /// The checks of all fields, in configuration order.
    checks: Vec<Box<dyn Check>>,
    /// One for each field.
    fields: Vec<FieldCounts>,
    count: u64,
    malformed: u64,
    first_position: u128,
    last_position: u128,
    times_ms: Option<(i64, i64)>,
}

/// Turns the records of one pipeline into check results.
pub struct Processor {
    pipeline: String,
    stream: String,
    window_size: u64,
    targets: Vec<TargetSpec>,
    extractor: Extractor,
    lanes: BTreeMap<u32, Lane>,
    closed: Vec<ClosedWindow>,
    failure: Option<Error>,
}

impl fmt::Debug for Processor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Processor")
            .field("pipeline", &self.pipeline)
            .field("window_size", &self.window_size)
            .field("targets", &self.targets)
            .finish_non_exhaustive()
    }
}

impl Processor {
    /// Checks the configuration, including that every check can be built.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] for a window size of zero, a repeated field or check name, a name
    /// with control characters, a rule that cannot be followed or settings a check refuses.
    pub fn new(
        pipeline: impl Into<String>,
        stream: impl Into<String>,
        window_size: u64,
        targets: Vec<TargetSpec>,
    ) -> Result<Self, Error> {
        let (pipeline, stream) = (pipeline.into(), stream.into());
        if window_size == 0 {
            return Err(Error::Config("window_size must be greater than 0".into()));
        }
        usable_name("pipeline", &pipeline)?;
        for (i, target) in targets.iter().enumerate() {
            usable_name("field", &target.field)?;
            if targets[..i].iter().any(|t| t.field == target.field) {
                return Err(Error::Config(format!(
                    "field '{}' is listed twice",
                    target.field
                )));
            }
            for (j, check) in target.checks.iter().enumerate() {
                usable_name("check", &check.name)?;
                if target.checks[..j].iter().any(|c| c.name == check.name) {
                    return Err(Error::Config(format!(
                        "field '{}' has two checks named '{}'; give one a different name",
                        target.field, check.name
                    )));
                }
            }
        }
        let extractor = Extractor::new(targets.iter().map(|t| t.path.as_str()))?;
        build_checks(&targets)?;

        Ok(Self {
            pipeline,
            stream,
            window_size,
            targets,
            extractor,
            lanes: BTreeMap::new(),
            closed: Vec::new(),
            failure: None,
        })
    }

    /// The windows completed since the last call.
    pub fn take_closed(&mut self) -> Vec<ClosedWindow> {
        std::mem::take(&mut self.closed)
    }

    /// An error that happened while a record was handled.
    pub fn take_failure(&mut self) -> Option<Error> {
        self.failure.take()
    }

    /// Records in windows that are not complete yet.
    #[must_use]
    pub fn open_records(&self) -> u64 {
        self.lanes.values().map(|lane| lane.count).sum()
    }

    fn add(&mut self, record: &Record<'_>) -> Result<(), Error> {
        let lane = match self.lanes.entry(record.lane) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(Lane {
                checks: build_checks(&self.targets)?,
                fields: vec![FieldCounts::default(); self.targets.len()],
                count: 0,
                malformed: 0,
                first_position: 0,
                last_position: 0,
                times_ms: None,
            }),
        };

        // The lane was rewound, for example after a rebalance: start the window again.
        if lane.count > 0 && record.position <= lane.last_position {
            for check in &mut lane.checks {
                let _discarded = check.finish();
            }
            lane.fields.fill(FieldCounts::default());
            lane.count = 0;
            lane.malformed = 0;
        }
        if lane.count == 0 {
            lane.first_position = record.position;
            lane.times_ms = None;
        }
        lane.last_position = record.position;
        if let Some(t) = record.timestamp_ms {
            lane.times_ms = Some(
                lane.times_ms
                    .map_or((t, t), |(first, last)| (first.min(t), last.max(t))),
            );
        }

        if self.extractor.extract(record.payload) {
            let mut checks = lane.checks.iter_mut();
            let fields = self.targets.iter().zip(&mut lane.fields);
            for (index, (target, counts)) in fields.enumerate() {
                let value = self.extractor.value(index, record.payload);
                counts.add(value);
                for check in checks.by_ref().take(target.checks.len()) {
                    check.observe(value);
                }
            }
        } else {
            lane.malformed += 1;
        }

        lane.count += 1;
        if lane.count >= self.window_size {
            let closed = close(
                &self.pipeline,
                &self.stream,
                &self.targets,
                record.lane,
                lane,
            );
            self.closed.push(closed);
        }
        Ok(())
    }
}

impl RecordHandler for Processor {
    fn record(&mut self, record: Record<'_>) {
        // After a failure nothing more is counted, so that nothing is committed past it.
        if self.failure.is_none()
            && let Err(error) = self.add(&record)
        {
            self.failure = Some(error);
        }
    }
}

fn usable_name(what: &str, name: &str) -> Result<(), Error> {
    if name.is_empty() || name.chars().any(char::is_control) {
        return Err(Error::Config(format!(
            "{what} name {name:?} must not be empty or contain control characters"
        )));
    }
    Ok(())
}

fn build_checks(targets: &[TargetSpec]) -> Result<Vec<Box<dyn Check>>, Error> {
    targets
        .iter()
        .flat_map(|target| &target.checks)
        .map(|check| (check.build)())
        .collect()
}

fn close(
    pipeline: &str,
    stream: &str,
    targets: &[TargetSpec],
    lane_number: u32,
    lane: &mut Lane,
) -> ClosedWindow {
    let time = |ms: i64| {
        jiff::Timestamp::from_millisecond(ms)
            .ok()
            .map(|t| t.to_string())
    };
    let window = Window {
        stream: stream.to_string(),
        lane: lane_number,
        first_position: lane.first_position,
        last_position: lane.last_position,
        record_count: lane.count,
        start_time: lane.times_ms.and_then(|(first, _)| time(first)),
        end_time: lane.times_ms.and_then(|(_, last)| time(last)),
        close_reason: CloseReason::Count,
    };
    let records = Records {
        evaluated: lane.count - lane.malformed,
        malformed: lane.malformed,
    };

    let mut checks = lane.checks.iter_mut();
    let mut results = Vec::new();
    for (target, counts) in targets.iter().zip(&lane.fields) {
        let extraction = serde_json::json!({
            "missing": counts.missing,
            "null": counts.null,
            "composite": counts.composite,
        });
        for (spec, check) in target.checks.iter().zip(checks.by_ref()) {
            let mut outcome = check.finish();
            outcome
                .details
                .insert("extraction".into(), extraction.clone());
            results.push(CheckResult {
                schema_version: RESULT_SCHEMA_VERSION,
                id: result_id(pipeline, &window, &target.field, &spec.name),
                pipeline: pipeline.to_string(),
                window: window.clone(),
                target: target.field.clone(),
                check: CheckId {
                    name: spec.name.clone(),
                    kind: spec.kind.clone(),
                },
                status: outcome.status,
                severity: outcome.severity,
                observed: outcome.observed,
                threshold: outcome.threshold,
                records,
                message: outcome.message,
                details: outcome.details,
            });
        }
    }

    let closed = ClosedWindow {
        lane: lane_number,
        last_position: lane.last_position,
        record_count: lane.count,
        results,
    };
    lane.fields.fill(FieldCounts::default());
    lane.count = 0;
    lane.malformed = 0;
    closed
}

/// The deterministic ID of a result, as defined in `docs/contracts.md`.
#[must_use]
pub fn result_id(pipeline: &str, window: &Window, target: &str, check: &str) -> String {
    let parts = [
        "dqstream.result.v1",
        pipeline,
        &window.stream,
        &window.lane.to_string(),
        &window.first_position.to_string(),
        &window.last_position.to_string(),
        target,
        check,
    ];
    let mut id = String::with_capacity(64);
    for byte in Sha256::digest(parts.join("\u{1f}")) {
        // Writing to a `String` cannot fail.
        let _ = write!(id, "{byte:02x}");
    }
    id
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{
        Check, CheckResult, Outcome, Record, RecordHandler, Severity, Status, Value,
    };

    use super::{CheckSpec, Processor, TargetSpec};

    /// Counts the numbers it has seen.
    #[derive(Default)]
    struct Numbers(u32);

    impl Check for Numbers {
        fn observe(&mut self, value: Value<'_>) {
            self.0 += u32::from(matches!(value, Value::Number(_)));
        }

        fn finish(&mut self) -> Outcome {
            Outcome {
                status: Status::Passed,
                severity: Severity::Info,
                observed: Some(f64::from(std::mem::take(&mut self.0))),
                threshold: None,
                message: String::new(),
                details: serde_json::Map::new(),
            }
        }
    }

    fn target(field: &str, names: &[&str]) -> TargetSpec {
        TargetSpec {
            field: field.into(),
            path: format!("$.{field}"),
            checks: names
                .iter()
                .map(|name| CheckSpec {
                    name: (*name).into(),
                    kind: "numbers".into(),
                    build: Box::new(|| Ok(Box::new(Numbers::default()))),
                })
                .collect(),
        }
    }

    fn processor(window_size: u64) -> Processor {
        Processor::new(
            "p",
            "orders",
            window_size,
            vec![target("amount", &["numbers"])],
        )
        .expect("a valid configuration")
    }

    fn feed(processor: &mut Processor, lane: u32, position: u128, payload: &str) {
        processor.record(Record {
            lane,
            position,
            timestamp_ms: Some(1_000 * i64::try_from(position).expect("small")),
            payload: payload.as_bytes(),
        });
    }

    fn only_result(processor: &mut Processor) -> CheckResult {
        let mut closed = processor.take_closed();
        assert_eq!(closed.len(), 1, "{closed:?}");
        closed.remove(0).results.remove(0)
    }

    #[test]
    fn each_lane_has_its_own_window() {
        let mut processor = processor(2);
        feed(&mut processor, 0, 10, r#"{"amount":1}"#);
        feed(&mut processor, 1, 70, r#"{"amount":2}"#);
        assert_eq!(processor.take_closed(), []);
        assert_eq!(processor.open_records(), 2);

        feed(&mut processor, 0, 11, r#"{"amount":null}"#);
        let result = only_result(&mut processor);
        assert_eq!(
            (
                result.window.lane,
                result.window.first_position,
                result.window.last_position
            ),
            (0, 10, 11)
        );
        assert_eq!(result.observed, Some(1.0));
        assert_eq!(
            result.window.start_time.as_deref(),
            Some("1970-01-01T00:00:10Z")
        );
        assert_eq!(
            result.window.end_time.as_deref(),
            Some("1970-01-01T00:00:11Z")
        );
        assert_eq!(processor.open_records(), 1);
    }

    #[test]
    fn the_next_window_starts_from_nothing() {
        let mut processor = processor(2);
        for position in 0..2 {
            feed(&mut processor, 0, position, r#"{"amount":1}"#);
        }
        processor.take_closed();
        for position in 2..4 {
            feed(&mut processor, 0, position, "{}");
        }
        let result = only_result(&mut processor);
        assert_eq!(result.observed, Some(0.0));
        assert_eq!(result.window.first_position, 2);
    }

    #[test]
    fn malformed_records_are_counted_and_not_observed() {
        let mut processor = processor(2);
        feed(&mut processor, 0, 0, "not json");
        feed(&mut processor, 0, 1, r#"{"amount":1}"#);
        let result = only_result(&mut processor);
        assert_eq!((result.records.evaluated, result.records.malformed), (1, 1));
        assert_eq!(result.observed, Some(1.0));
    }

    #[test]
    fn a_rewound_lane_starts_its_window_again() {
        let mut processor = processor(3);
        for position in [5, 6, 5, 6] {
            feed(&mut processor, 0, position, r#"{"amount":1}"#);
        }
        assert_eq!(processor.take_closed(), []);
        feed(&mut processor, 0, 7, r#"{"amount":1}"#);
        let result = only_result(&mut processor);
        assert_eq!(result.window.first_position, 5);
        assert_eq!(result.observed, Some(3.0));
    }

    #[test]
    fn counts_what_could_not_be_read_for_each_field() {
        let targets = vec![target("a", &["numbers"]), target("b", &["numbers"])];
        let mut processor = Processor::new("p", "s", 4, targets).expect("a valid configuration");
        for (position, payload) in (0..).zip([
            r#"{"a":1,"b":[1]}"#,
            r#"{"a":null,"b":{}}"#,
            r#"{"b":null}"#,
            "not json",
        ]) {
            feed(&mut processor, 0, position, payload);
        }
        let closed = processor.take_closed().remove(0);
        let extraction: Vec<_> = closed
            .results
            .iter()
            .map(|result| result.details["extraction"].clone())
            .collect();
        assert_eq!(
            extraction,
            [
                serde_json::json!({ "missing": 1, "null": 1, "composite": 0 }),
                serde_json::json!({ "missing": 0, "null": 1, "composite": 2 }),
            ]
        );
    }

    /// The first example of `docs/contracts.md` states this ID for this window.
    #[test]
    fn the_result_id_follows_the_contract() {
        let mut processor = Processor::new(
            "orders-quality",
            "orders",
            1000,
            vec![target("amount", &["null_ratio"])],
        )
        .expect("a valid configuration");
        for position in 1000..2000 {
            feed(&mut processor, 0, position, "{}");
        }
        assert_eq!(
            only_result(&mut processor).id,
            "cc1f37ef8b3c25f4cda7ec014ccf25d065816cc433ba2b5efa0ef3a56ec5a1e6"
        );
    }

    #[test]
    fn refuses_names_that_would_make_ids_ambiguous() {
        for targets in [
            vec![target("a", &["x", "x"])],
            vec![target("a", &["x"]), target("a", &["y"])],
            vec![target("a", &["x\u{1f}y"])],
        ] {
            assert!(Processor::new("p", "s", 1, targets).is_err());
        }
    }
}
