// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Properties of the windows of a pipeline with the built-in checks: how the records of several
//! lanes merge into windows, and what rewinds, revocations and idle time do to them.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    time::{Duration, Instant},
};

use dqstream_processor::{
    CheckSpec, ClosedWindow, MAX_VALUE_BYTES, Processor, TargetSpec, ViolationSettings,
    WindowLimits, result_id,
};
use dqstream_provider_standard::{
    DuplicateRatio, DuplicateRatioSettings, NullRatio, NullRatioSettings,
};
use dqstream_sdk::{
    CheckResult, CloseReason, Record, RecordHandler, Status, Violation, Violations, Window,
};
use proptest::{collection::vec, prelude::*, sample::select};
use serde_json::{Value as Json, json};

/// The threshold of every check.
const MAX: f64 = 0.25;

/// The fields every record can have.
const FIELDS: [&str; 2] = ["a", "b"];

/// The checks of every field.
const CHECKS: [&str; 2] = ["null_ratio", "duplicate_ratio"];

/// What a record holds: the value of each field as JSON text, or `None` without the field.
/// A record without any of them is not JSON at all.
type Payload = Option<[Option<&'static str>; 2]>;

/// One record; its time is in seconds after the Unix epoch.
#[derive(Debug, Clone, Copy)]
struct Read {
    lane: u32,
    position: u128,
    second: Option<i64>,
    payload: Payload,
}

/// What happens to a processor.
#[derive(Debug, Clone)]
enum Event {
    /// A record, this far after the last one of its lane; 0 or less reads again.
    Read {
        lane: u32,
        step: i8,
        second: Option<i64>,
        payload: Payload,
    },
    /// Lanes are taken away.
    Revoke(BTreeSet<u32>),
    /// This many seconds pass and idle windows are looked for.
    Look(u64),
    /// The idle clocks start again.
    RestartClocks,
    /// The completed windows are taken.
    Take,
}

/// How a pipeline is configured, as far as it matters here.
#[derive(Debug, Clone, Copy)]
struct Setup {
    /// Close after this many records.
    records: u64,
    /// Close when the records span this many seconds.
    duration: Option<i64>,
    /// Close after this many quiet seconds.
    idle: Option<u64>,
    /// Records a result lists.
    listed: usize,
    /// Whether it lists their values.
    values: bool,
}

impl Setup {
    fn processor(self) -> Processor {
        let limits = WindowLimits {
            records: Some(self.records),
            duration: self.duration.map(|s| Duration::from_secs(s.unsigned_abs())),
            idle: self.idle.map(Duration::from_secs),
        };
        let violations = ViolationSettings {
            max_records: self.listed,
            include_values: self.values,
        };
        let targets = FIELDS
            .iter()
            .map(|field| TargetSpec {
                field: (*field).into(),
                path: format!("$.{field}"),
                checks: vec![
                    CheckSpec {
                        name: CHECKS[0].into(),
                        kind: CHECKS[0].into(),
                        violations,
                        alert_after: None,
                        build: Box::new(|| {
                            let settings = NullRatioSettings {
                                max_null_ratio: MAX,
                            };
                            Ok(Box::new(NullRatio::new(&settings)?))
                        }),
                    },
                    CheckSpec {
                        name: CHECKS[1].into(),
                        kind: CHECKS[1].into(),
                        violations,
                        alert_after: None,
                        build: Box::new(|| {
                            let settings = DuplicateRatioSettings {
                                max_duplicate_ratio: MAX,
                                max_distinct_values: 1_000,
                            };
                            Ok(Box::new(DuplicateRatio::new(&settings)?))
                        }),
                    },
                ],
            })
            .collect();
        Processor::new("p", "s", limits, targets).expect("a valid configuration")
    }
}

fn feed(processor: &mut Processor, read: Read) {
    let text = read.payload.map_or_else(
        || "not json".to_string(),
        |fields| {
            let held: Vec<String> = FIELDS
                .iter()
                .zip(fields)
                .filter_map(|(name, value)| Some(format!("\"{name}\":{}", value?)))
                .collect();
            format!("{{{}}}", held.join(","))
        },
    );
    processor.record(Record {
        lane: read.lane,
        position: read.position,
        timestamp_ms: read.second.map(|second| second * 1_000),
        payload: text.as_bytes(),
    });
}

/// What the test says a result has to hold; the message is left out.
#[derive(Debug, PartialEq)]
struct Expected {
    id: String,
    window: Window,
    target: String,
    check: String,
    evaluated: u64,
    malformed: u64,
    status: Status,
    observed: Option<f64>,
    violations: Option<Violations>,
    extraction: Json,
}

impl Expected {
    fn of(result: CheckResult) -> Self {
        Self {
            id: result.id,
            window: result.window,
            target: result.target,
            check: result.check.name,
            evaluated: result.records.evaluated,
            malformed: result.records.malformed,
            status: result.status,
            observed: result.observed,
            violations: result.violations,
            extraction: result.details["extraction"].clone(),
        }
    }
}

/// The results of a window, worked out from all its records at once.
#[expect(clippy::cast_precision_loss, reason = "windows of a few records")]
fn results_of(setup: Setup, records: &[Read], close_reason: CloseReason) -> Vec<Expected> {
    let time = |second: i64| format!("1970-01-01T00:00:{second:02}Z");
    let seconds: Vec<i64> = records.iter().filter_map(|read| read.second).collect();
    let window = Window {
        stream: "s".into(),
        lane: records[0].lane,
        first_position: records[0].position,
        last_position: records[records.len() - 1].position,
        record_count: records.len() as u64,
        start_time: seconds.iter().min().copied().map(time),
        end_time: seconds.iter().max().copied().map(time),
        close_reason,
    };
    let read: Vec<_> = records
        .iter()
        .filter_map(|read| Some((read.position, read.payload?)))
        .collect();

    let mut results = Vec::new();
    for (index, field) in FIELDS.iter().enumerate() {
        let held = |wanted: fn(Option<&str>) -> bool| {
            read.iter()
                .filter(|(_, fields)| wanted(fields[index]))
                .count()
        };
        let extraction = json!({
            "missing": held(|value| value.is_none()),
            "null": held(|value| value == Some("null")),
            "composite": held(|value| value.is_some_and(|v| v.starts_with(['[', '{']))),
        });
        for check in CHECKS {
            let mut seen = BTreeSet::new();
            let mut considered = 0_usize;
            let mut broken = Vec::new();
            for &(position, fields) in &read {
                let value = fields[index];
                let breaks = if check == "null_ratio" {
                    considered += 1;
                    value.is_none() || value == Some("null")
                } else {
                    // The values used here are written in one way each.
                    match value {
                        Some(text) if text != "null" && !text.starts_with(['[', '{']) => {
                            considered += 1;
                            !seen.insert(text)
                        }
                        _ => false,
                    }
                };
                if breaks {
                    broken.push(Violation {
                        position,
                        value: value
                            .filter(|_| setup.values)
                            .map(|v| serde_json::from_str(v).expect("JSON")),
                        truncated: false,
                    });
                }
            }
            let observed = (considered > 0).then(|| broken.len() as f64 / considered as f64);
            let status = match observed {
                None => Status::Error,
                Some(ratio) if ratio <= MAX => Status::Passed,
                Some(_) => Status::Failed,
            };
            let count = broken.len() as u64;
            broken.truncate(setup.listed);
            results.push(Expected {
                id: result_id("p", &window, field, check),
                window: window.clone(),
                target: (*field).into(),
                check: check.into(),
                evaluated: read.len() as u64,
                malformed: (records.len() - read.len()) as u64,
                status,
                observed,
                violations: (count > 0).then_some(Violations {
                    count,
                    records: broken,
                }),
                extraction: extraction.clone(),
            });
        }
    }
    results
}

/// The open window of a lane, kept as the records themselves, which the processor must not do.
#[derive(Debug, Default)]
struct OpenWindow {
    records: Vec<Read>,
    touched: bool,
    quiet_since: Option<Instant>,
}

/// The windows as the documentation describes them.
#[derive(Debug)]
struct Model {
    setup: Setup,
    lanes: BTreeMap<u32, OpenWindow>,
    closed: Vec<(u32, Vec<Expected>)>,
}

impl Model {
    fn read(&mut self, read: Read) {
        let Setup {
            records, duration, ..
        } = self.setup;
        let lane = self.lanes.entry(read.lane).or_default();
        // A lane read again from an earlier record starts its window again.
        if lane
            .records
            .last()
            .is_some_and(|last| read.position <= last.position)
        {
            lane.records.clear();
        }
        let opened = lane.records.iter().find_map(|r| r.second);
        if let (Some(duration), Some(opened), Some(now)) = (duration, opened, read.second)
            && now - opened >= duration
        {
            let results = results_of(self.setup, &lane.records, CloseReason::Duration);
            self.closed.push((read.lane, results));
            lane.records.clear();
        }
        lane.records.push(read);
        lane.touched = true;
        if lane.records.len() as u64 >= records {
            let results = results_of(self.setup, &lane.records, CloseReason::Count);
            self.closed.push((read.lane, results));
            lane.records.clear();
        }
    }

    fn look(&mut self, now: Instant) {
        let Some(idle) = self.setup.idle else { return };
        for (&number, lane) in &mut self.lanes {
            if lane.records.is_empty() || std::mem::take(&mut lane.touched) {
                lane.quiet_since = None;
                continue;
            }
            let since = *lane.quiet_since.get_or_insert(now);
            if now - since >= Duration::from_secs(idle) {
                let results = results_of(self.setup, &lane.records, CloseReason::Idle);
                self.closed.push((number, results));
                lane.records.clear();
            }
        }
    }

    fn open_records(&self) -> u64 {
        self.lanes.values().map(|l| l.records.len() as u64).sum()
    }
}

fn payload() -> impl Strategy<Value = Payload> {
    let value = select(
        &[
            None,
            Some("null"),
            Some("true"),
            Some("1"),
            Some("2"),
            Some(r#""1""#),
            Some(r#""x""#),
            Some("[1]"),
            Some("{}"),
        ][..],
    );
    prop_oneof![
        8 => [value.clone(), value].prop_map(Some),
        1 => Just(None),
    ]
}

/// Times are in any order, and sometimes missing.
fn second() -> impl Strategy<Value = Option<i64>> {
    prop::option::weighted(0.8, 0_i64..40)
}

fn setup() -> impl Strategy<Value = Setup> {
    // Sizes are large enough that the other two limits often end a window first.
    (
        1_u64..10,
        prop::option::of(1_i64..25),
        prop::option::of(1_u64..10),
        0_usize..4,
        any::<bool>(),
    )
        .prop_map(|(records, duration, idle, listed, values)| Setup {
            records,
            duration,
            idle,
            listed,
            values,
        })
}

fn event() -> impl Strategy<Value = Event> {
    prop_oneof![
        20 => (0_u32..3, prop_oneof![8 => 1_i8..4, 1 => -5_i8..1], second(), payload())
            .prop_map(|(lane, step, second, payload)| Event::Read { lane, step, second, payload }),
        1 => prop::collection::btree_set(0_u32..3, 0..3).prop_map(Event::Revoke),
        3 => (0_u64..8).prop_map(Event::Look),
        1 => Just(Event::RestartClocks),
        2 => Just(Event::Take),
    ]
}

/// Records of `lanes` lanes in the order they arrive, each lane with increasing positions.
fn stream(lanes: u32, length: Range<usize>) -> impl Strategy<Value = Vec<Read>> {
    vec((0..lanes, 1_u128..4, second(), payload()), length).prop_map(|records| {
        let mut positions = BTreeMap::new();
        records
            .into_iter()
            .map(|(lane, step, second, payload)| {
                let position = positions.entry(lane).or_insert(0);
                *position += step;
                Read {
                    lane,
                    position: *position,
                    second,
                    payload,
                }
            })
            .collect()
    })
}

/// The windows a new processor makes of the records.
fn windows_of(setup: Setup, records: impl IntoIterator<Item = Read>) -> Vec<ClosedWindow> {
    let mut processor = setup.processor();
    for read in records {
        feed(&mut processor, read);
    }
    processor.take_closed()
}

fn of_lane(windows: &[ClosedWindow], lane: u32) -> Vec<ClosedWindow> {
    windows
        .iter()
        .filter(|window| window.lane == lane)
        .cloned()
        .collect()
}

fn compare_taken(processor: &mut Processor, model: &mut Model) -> Result<(), TestCaseError> {
    let taken = processor.take_closed();
    let expected = std::mem::take(&mut model.closed);
    prop_assert_eq!(taken.len(), expected.len());
    for (window, (lane, results)) in taken.into_iter().zip(expected) {
        prop_assert_eq!(window.lane, lane);
        prop_assert_eq!(window.last_position, results[0].window.last_position);
        prop_assert_eq!(window.record_count, results[0].window.record_count);
        let found: Vec<Expected> = window.results.into_iter().map(Expected::of).collect();
        prop_assert_eq!(found, results);
    }
    Ok(())
}

proptest! {
    /// Whatever happens, the windows and their ratios and violations are those that come of
    /// working each window out from its records.
    #[test]
    fn windows_are_as_worked_out_from_their_records(
        setup in setup(),
        events in vec(event(), 0..80),
    ) {
        let mut processor = setup.processor();
        let mut model = Model { setup, lanes: BTreeMap::new(), closed: Vec::new() };
        let mut positions: BTreeMap<u32, u128> = BTreeMap::new();
        let mut now = Instant::now();
        for event in events {
            match event {
                Event::Read { lane, step, second, payload } => {
                    let position = positions.entry(lane).or_insert(10);
                    *position = position.saturating_add_signed(i128::from(step));
                    let read = Read { lane, position: *position, second, payload };
                    feed(&mut processor, read);
                    model.read(read);
                }
                Event::Revoke(lanes) => {
                    let lanes: Vec<u32> = lanes.into_iter().collect();
                    processor.revoked(&lanes);
                    model.lanes.retain(|lane, _| !lanes.contains(lane));
                    model.closed.retain(|(lane, _)| !lanes.contains(lane));
                }
                Event::Look(seconds) => {
                    now += Duration::from_secs(seconds);
                    processor.close_idle(now);
                    model.look(now);
                }
                Event::RestartClocks => {
                    processor.restart_idle_clocks();
                    for lane in model.lanes.values_mut() {
                        lane.quiet_since = None;
                    }
                }
                Event::Take => compare_taken(&mut processor, &mut model)?,
            }
            prop_assert_eq!(processor.open_records(), model.open_records());
            prop_assert!(processor.take_failure().is_none());
        }
        compare_taken(&mut processor, &mut model)?;
    }

    #[test]
    fn how_lanes_are_interleaved_changes_no_window(setup in setup(), records in stream(3, 0..60)) {
        let together = windows_of(setup, records.iter().copied());
        for lane in 0..3 {
            let alone = windows_of(setup, records.iter().copied().filter(|r| r.lane == lane));
            prop_assert_eq!(of_lane(&together, lane), alone);
        }
    }

    /// The behavior contract: after a restart, the records that were not committed give the
    /// windows they would have given.
    #[test]
    fn reading_on_after_a_commit_gives_the_same_windows(
        setup in setup(),
        records in stream(3, 0..60),
    ) {
        let all = windows_of(setup, records.iter().copied());
        for lane in 0..3 {
            let windows = of_lane(&all, lane);
            for (index, window) in windows.iter().enumerate() {
                let rest = records
                    .iter()
                    .copied()
                    .filter(|r| r.lane == lane && r.position > window.last_position);
                prop_assert_eq!(windows_of(setup, rest), &windows[index + 1..]);
            }
        }
    }

    /// A lane that is read again from an earlier record, after a rewind or after it was taken
    /// away and came back, gives from there on what a new processor gives.
    #[test]
    fn a_lane_read_again_starts_from_nothing(
        setup in setup(),
        one in stream(1, 1..40),
        stop in any::<prop::sample::Index>(),
        back in any::<prop::sample::Index>(),
        revoked in any::<bool>(),
    ) {
        let stop = stop.index(one.len()) + 1;
        let back = back.index(stop);

        let mut processor = setup.processor();
        for &read in &one[..stop] {
            feed(&mut processor, read);
        }
        processor.take_closed();
        // A revocation is what says so when reading goes on further than before.
        let again = if revoked {
            processor.revoked(&[0]);
            &one[stop..]
        } else {
            &one[back..]
        };
        for &read in again {
            feed(&mut processor, read);
        }
        prop_assert_eq!(processor.take_closed(), windows_of(setup, again.iter().copied()));
    }

    #[test]
    fn a_listed_string_is_the_longest_start_that_fits(
        characters in vec(prop_oneof![Just('a'), Just('é'), Just('€'), Just('🦀'), any::<char>()], 0..200),
    ) {
        let text: String = characters.into_iter().collect();
        let setup = Setup { records: 2, duration: None, idle: None, listed: 1, values: true };
        let mut processor = setup.processor();
        let payload = json!({ "a": text }).to_string();
        for position in 0..2 {
            processor.record(Record {
                lane: 0,
                position,
                timestamp_ms: None,
                payload: payload.as_bytes(),
            });
        }
        // The second result is the duplicate ratio of `a`, broken by the second record.
        let result = processor.take_closed().remove(0).results.remove(1);
        let listed = result.violations.expect("a repeat").records.remove(0);
        let kept = listed.value.as_ref().and_then(Json::as_str).expect("a string");
        prop_assert!(text.starts_with(kept));
        prop_assert!(kept.len() <= MAX_VALUE_BYTES);
        prop_assert_eq!(listed.truncated, kept.len() < text.len());
        if let Some(next) = text[kept.len()..].chars().next() {
            prop_assert!(kept.len() + next.len_utf8() > MAX_VALUE_BYTES);
        }
    }
}
