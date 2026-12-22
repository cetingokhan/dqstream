// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Windows per lane, closed by record count, by record time or for lack of data.
//!
//! Count and time windows depend only on the records and their order, so reading the same
//! records again gives the same windows. Closing an idle window depends on the clock.

use std::{
    collections::BTreeMap,
    fmt::{self, Write as _},
    num::NonZeroU32,
    time::{Duration, Instant},
};

use dqstream_sdk::{
    AlertState, Check, CheckId, CheckResult, CloseReason, Error, Flow, Observation,
    RESULT_SCHEMA_VERSION, Record, RecordHandler, Records, Value, Window,
};
use sha2::{Digest, Sha256};

use crate::{
    AlertCounter, Extractor, Footprint, ViolationSettings, alerts::Alerts, violations::Judge,
};

/// Makes a fresh instance of a check; each lane needs its own.
pub type CheckBuilder = Box<dyn Fn() -> Result<Box<dyn Check>, Error> + Send>;

/// One configured check of a field.
pub struct CheckSpec {
    /// Unique per field.
    pub name: String,
    /// Kind of the check, as registered by its provider.
    pub kind: String,
    /// What the results say about the records that break the rule.
    pub violations: ViolationSettings,
    /// Failing windows in a row, within a lane, after which the results say that the check
    /// alerts; `None` counts nothing and says nothing about alerts.
    pub alert_after: Option<NonZeroU32>,
    /// Makes an instance of the check.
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
    /// Name of the field, as results report it.
    pub field: String,
    /// A `json_root` rule such as `$.payload.amount`.
    pub path: String,
    /// The checks that look at this field.
    pub checks: Vec<CheckSpec>,
}

/// When a window closes. `records` must be set; the others close a window earlier.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowLimits {
    /// Close after this many records. [`Processor::new`] refuses limits without it.
    pub records: Option<u64>,
    /// Close when a record is at least this much later than the first one of the window,
    /// going by record timestamps. That record starts the next window. A window that begins
    /// with a record dated ahead may never end this way, which is why `records` is required.
    pub duration: Option<Duration>,
    /// Close when no record has arrived for this long.
    pub idle: Option<Duration>,
}

/// Parses a duration such as `30s`, `5m` or `1h 30m`.
///
/// # Arguments
///
/// * `text` - a number with a unit, or several of them.
///
/// # Errors
///
/// Returns [`Error::Config`] if the text is not a duration greater than zero.
pub fn parse_duration(text: &str) -> Result<Duration, Error> {
    text.parse::<jiff::SignedDuration>()
        .ok()
        .and_then(|duration| Duration::try_from(duration).ok())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| {
            Error::Config(format!(
                "'{text}' is not a duration; write for example 30s or 5m"
            ))
        })
}

/// A window that is complete and whose results are waiting to be published.
#[derive(Debug, Clone, PartialEq)]
pub struct ClosedWindow {
    /// Lane the window belongs to.
    pub lane: u32,
    /// The position that may be committed once the results are stored.
    pub last_position: u128,
    /// How many records the window held.
    pub record_count: u64,
    /// One result for each check of each field.
    pub results: Vec<CheckResult>,
}

/// What could not be read as a plain value of one field, in one window.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FieldCounts {
    /// Records that had no such field.
    missing: u64,
    /// Records that held `null`.
    null: u64,
    /// An object or an array where a value was expected.
    composite: u64,
}

impl FieldCounts {
    /// Counts the value, if it is not a plain one.
    ///
    /// # Arguments
    ///
    /// * `value` - what one record holds in the field.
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
pub(crate) struct Lane {
    /// The checks of all fields, in configuration order.
    checks: Vec<Judge>,
    /// One for each field.
    fields: Vec<FieldCounts>,
    /// Records so far, the malformed ones included.
    count: u64,
    /// Records that could not be read.
    malformed: u64,
    /// Position of the first record.
    first_position: u128,
    /// Position of the latest record.
    last_position: u128,
    /// Earliest and latest record time.
    times_ms: Option<(i64, i64)>,
    /// Time of the first record that had one; time windows are measured from it.
    opened_ms: Option<i64>,
    /// A record arrived since the last look for idle windows.
    touched: bool,
    /// When a look for idle windows first found nothing new, if nothing has arrived since.
    quiet_since: Option<Instant>,
}

/// Turns the records of one pipeline into check results.
pub struct Processor {
    /// Name of the pipeline, as results report it.
    pipeline: String,
    /// Name of the stream, as results report it.
    stream: String,
    /// When a window closes.
    limits: WindowLimits,
    /// The fields and their checks, in configuration order.
    targets: Vec<TargetSpec>,
    /// Reads those fields from a record.
    extractor: Extractor,
    /// The open window of each lane seen so far.
    lanes: BTreeMap<u32, Lane>,
    /// Failing windows in a row, of the checks that alert only after several.
    alerts: Alerts,
    /// Completed windows that were not taken yet.
    closed: Vec<ClosedWindow>,
    /// The first error while handling a record; nothing is counted after it.
    failure: Option<Error>,
    /// Lanes taken away since the last call of [`Processor::take_revoked`].
    revoked: Vec<u32>,
}

impl fmt::Debug for Processor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Processor")
            .field("pipeline", &self.pipeline)
            .field("limits", &self.limits)
            .field("targets", &self.targets)
            .finish_non_exhaustive()
    }
}

impl Processor {
    /// Checks the configuration, including that every check can be built.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - name of the pipeline, as results report it; part of every result ID.
    /// * `stream` - name of the topic or file being read, as results report it; part of every result ID.
    /// * `limits` - when a window closes.
    /// * `targets` - the fields to check, at least one, each with at least one check.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] for windows that would never close, a field without checks, a
    /// repeated field or check name, a name with control characters, a rule that cannot be
    /// followed, a violation limit above [`MAX_VIOLATION_RECORDS`](crate::MAX_VIOLATION_RECORDS)
    /// or settings a check refuses.
    pub fn new(
        pipeline: impl Into<String>,
        stream: impl Into<String>,
        limits: WindowLimits,
        targets: Vec<TargetSpec>,
    ) -> Result<Self, Error> {
        let (pipeline, stream) = (pipeline.into(), stream.into());
        if limits.records == Some(0) {
            return Err(Error::Config("window_size must be greater than 0".into()));
        }
        if limits.records.is_none() {
            return Err(Error::Config(if limits.duration.is_some() {
                "window_duration needs window_size as well: without it, a record dated ahead \
                 can keep a window open for good"
                    .into()
            } else {
                "processing needs window_size".into()
            }));
        }
        usable_name("pipeline", &pipeline)?;
        if targets.is_empty() {
            return Err(Error::Config("targets must list at least one field".into()));
        }
        for (i, target) in targets.iter().enumerate() {
            usable_name("field", &target.field)?;
            if target.checks.is_empty() {
                return Err(Error::Config(format!(
                    "field '{}' has no checks",
                    target.field
                )));
            }
            Extractor::new([target.path.as_str()])
                .map_err(|e| Error::Config(format!("field '{}': {e}", target.field)))?;
            if targets[..i].iter().any(|t| t.field == target.field) {
                return Err(Error::Config(format!(
                    "field '{}' is listed twice",
                    target.field
                )));
            }
            for (j, check) in target.checks.iter().enumerate() {
                usable_name("check", &check.name)?;
                check.violations.validate().map_err(|e| {
                    Error::Config(format!(
                        "field '{}', check '{}': {e}",
                        target.field, check.name
                    ))
                })?;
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
            limits,
            targets,
            extractor,
            lanes: BTreeMap::new(),
            alerts: Alerts::default(),
            closed: Vec::new(),
            failure: None,
            revoked: Vec::new(),
        })
    }

    /// How many lanes have a window: those records were read from and that were not taken away.
    #[must_use]
    pub fn lanes(&self) -> usize {
        self.lanes.len()
    }

    /// What the processor can hold in memory with these settings, for any number of lanes.
    ///
    /// # Arguments
    ///
    /// * `batch` - most records that are read before the completed windows are taken.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a check cannot be built.
    pub fn footprint(&self, batch: u64) -> Result<Footprint, Error> {
        let records = self.limits.records.unwrap_or(1).max(1);
        let checks = build_checks(&self.targets)?;
        Ok(Footprint::new(&self.targets, &checks, records, batch))
    }

    /// The windows completed since the last call.
    pub fn take_closed(&mut self) -> Vec<ClosedWindow> {
        std::mem::take(&mut self.closed)
    }

    /// The lanes that were taken away since the last call, so that nothing is done for them that
    /// has not been done yet.
    pub fn take_revoked(&mut self) -> Vec<u32> {
        std::mem::take(&mut self.revoked)
    }

    /// Notes that the records of `lane` up to and including `position` will not be read again
    /// by a restart, so that less has to be remembered about them.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    /// * `position` - the last committed record.
    pub fn committed(&mut self, lane: u32, position: u128) {
        self.alerts.committed(lane, position);
    }

    /// The failing windows in a row of every check that alerts only after several, to be kept
    /// across restarts.
    #[must_use]
    pub fn alert_counters(&self) -> Vec<AlertCounter> {
        self.alerts.save(&self.targets)
    }

    /// Continues counting from what [`Processor::alert_counters`] returned earlier. Call it
    /// before the first record.
    ///
    /// # Arguments
    ///
    /// * `saved` - counters of checks that are not configured to count are dropped.
    pub fn restore_alert_counters(&mut self, saved: Vec<AlertCounter>) {
        self.alerts.restore(&self.targets, saved);
    }

    /// An error that happened while a record was handled.
    pub fn take_failure(&mut self) -> Option<Error> {
        self.failure.take()
    }

    /// How long a lane may be quiet before its window closes, if that is configured.
    #[must_use]
    pub fn idle_timeout(&self) -> Option<Duration> {
        self.limits.idle
    }

    /// Closes the windows of lanes that have had no record for the idle timeout.
    ///
    /// Call it regularly; a lane counts as quiet from the first call that finds nothing new.
    ///
    /// # Arguments
    ///
    /// * `now` - the current time, which quiet lanes are measured against.
    pub fn close_idle(&mut self, now: Instant) {
        let Some(timeout) = self.limits.idle else {
            return;
        };
        for (&number, lane) in &mut self.lanes {
            if lane.count == 0 || std::mem::take(&mut lane.touched) {
                lane.quiet_since = None;
                continue;
            }
            let since = *lane.quiet_since.get_or_insert(now);
            if now.saturating_duration_since(since) >= timeout {
                let closed = close(
                    &self.pipeline,
                    &self.stream,
                    &self.targets,
                    number,
                    lane,
                    CloseReason::Idle,
                    &mut self.alerts,
                );
                self.closed.push(closed);
            }
        }
    }

    /// Forgets how long lanes have been quiet. For when records were not asked for a while.
    pub fn restart_idle_clocks(&mut self) {
        for lane in self.lanes.values_mut() {
            lane.quiet_since = None;
        }
    }

    /// Records in windows that are not complete yet.
    #[must_use]
    pub fn open_records(&self) -> u64 {
        self.lanes.values().map(|lane| lane.count).sum()
    }

    /// Counts one record into the window of its lane, closing the windows it completes.
    ///
    /// # Arguments
    ///
    /// * `record` - the record to count; its lane decides which window.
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
                opened_ms: None,
                touched: false,
                quiet_since: None,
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
        // A record beyond the duration closes the window before it, and starts the next one.
        if lane.count > 0
            && let (Some(duration), Some(opened), Some(now)) =
                (self.limits.duration, lane.opened_ms, record.timestamp_ms)
            && u128::try_from(now.saturating_sub(opened)).is_ok_and(|ms| ms >= duration.as_millis())
        {
            let closed = close(
                &self.pipeline,
                &self.stream,
                &self.targets,
                record.lane,
                lane,
                CloseReason::Duration,
                &mut self.alerts,
            );
            self.closed.push(closed);
        }
        if lane.count == 0 {
            lane.first_position = record.position;
            lane.times_ms = None;
            lane.opened_ms = None;
        }
        lane.opened_ms = lane.opened_ms.or(record.timestamp_ms);
        lane.touched = true;
        lane.last_position = record.position;
        if let Some(t) = record.timestamp_ms {
            lane.times_ms = Some(
                lane.times_ms
                    .map_or((t, t), |(first, last)| (first.min(t), last.max(t))),
            );
        }

        // A record without a payload has nothing to read, so it counts as malformed.
        if let Some(payload) = record.payload
            && self.extractor.extract(payload)
        {
            let mut checks = lane.checks.iter_mut();
            let fields = self.targets.iter().zip(&mut lane.fields);
            for (index, (target, counts)) in fields.enumerate() {
                let value = self.extractor.value(index, payload);
                counts.add(value);
                let observation = Observation::new(record.position, value);
                for check in checks.by_ref().take(target.checks.len()) {
                    check.observe(observation);
                }
            }
        } else {
            lane.malformed += 1;
        }

        lane.count += 1;
        if self.limits.records.is_some_and(|size| lane.count >= size) {
            let closed = close(
                &self.pipeline,
                &self.stream,
                &self.targets,
                record.lane,
                lane,
                CloseReason::Count,
                &mut self.alerts,
            );
            self.closed.push(closed);
        }
        Ok(())
    }
}

impl RecordHandler for Processor {
    fn record(&mut self, record: Record<'_>) -> Flow {
        // After a failure nothing more is counted, so that nothing is committed past it.
        if self.failure.is_none() {
            match self.add(&record) {
                Ok(()) => return Flow::Continue,
                Err(error) => self.failure = Some(error),
            }
        }
        Flow::Stop
    }

    /// Drops the windows of the lanes, the completed ones that were not taken included, so that
    /// nothing of them is published or committed. A lane that comes back starts a new window.
    fn revoked(&mut self, lanes: &[u32]) {
        for lane in lanes {
            self.lanes.remove(lane);
        }
        self.alerts.revoked(lanes);
        self.revoked.extend_from_slice(lanes);
        self.closed.retain(|window| !lanes.contains(&window.lane));
    }
}

/// Refuses a name that is empty or would make result IDs ambiguous; `what` says whose name it is.
///
/// # Arguments
///
/// * `what` - whose name it is, for the message, such as `field`.
/// * `name` - the name to look at.
fn usable_name(what: &str, name: &str) -> Result<(), Error> {
    if name.is_empty() || name.chars().any(char::is_control) {
        return Err(Error::Config(format!(
            "{what} name {name:?} must not be empty or contain control characters"
        )));
    }
    Ok(())
}

/// A fresh instance of every check, in the order of the fields.
///
/// # Arguments
///
/// * `targets` - the fields whose checks are built.
fn build_checks(targets: &[TargetSpec]) -> Result<Vec<Judge>, Error> {
    targets
        .iter()
        .flat_map(|target| &target.checks)
        .map(|check| Ok(Judge::new((check.build)()?, check.violations)))
        .collect()
}

/// Turns the verdicts on a lane's window into results, and empties the window.
///
/// # Arguments
///
/// * `pipeline` - name of the pipeline.
/// * `stream` - name of the stream.
/// * `targets` - the fields, in the order the lane's checks were built in.
/// * `lane_number` - which lane the window is of.
/// * `lane` - the open window; it is empty afterwards.
/// * `close_reason` - why it ends now.
/// * `alerts` - counts the window for the checks that alert only after several failing ones.
fn close(
    pipeline: &str,
    stream: &str,
    targets: &[TargetSpec],
    lane_number: u32,
    lane: &mut Lane,
    close_reason: CloseReason,
    alerts: &mut Alerts,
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
        close_reason,
    };
    let records = Records {
        evaluated: lane.count - lane.malformed,
        malformed: lane.malformed,
    };

    let id_prefix = id_prefix(pipeline, &window);
    let mut results = Vec::with_capacity(lane.checks.len());
    let mut checks = lane.checks.iter_mut();
    for (target, counts) in targets.iter().zip(&lane.fields) {
        let extraction = serde_json::json!({
            "missing": counts.missing,
            "null": counts.null,
            "composite": counts.composite,
        });
        for (spec, check) in target.checks.iter().zip(checks.by_ref()) {
            let (mut outcome, violations) = check.finish();
            outcome
                .details
                .insert("extraction".into(), extraction.clone());
            // One result per check, so their number is the index of this one.
            let alert = spec.alert_after.map(|after| {
                let consecutive_failures = alerts.count(
                    lane_number,
                    results.len(),
                    window.first_position,
                    window.last_position,
                    outcome.status,
                );
                AlertState {
                    consecutive_failures,
                    // Not looking at the status: a window the check could not decide leaves
                    // the row as it is, and so whether it alerts.
                    firing: consecutive_failures >= after.get(),
                }
            });
            results.push(CheckResult {
                schema_version: RESULT_SCHEMA_VERSION,
                id: id_of(&id_prefix, &target.field, &spec.name),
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
                violations,
                alert,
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
///
/// # Arguments
///
/// * `pipeline` - name of the pipeline.
/// * `window` - the records covered; its stream, lane and positions are used.
/// * `target` - the configured field.
/// * `check` - name of the check, not its kind.
#[must_use]
pub fn result_id(pipeline: &str, window: &Window, target: &str, check: &str) -> String {
    id_of(&id_prefix(pipeline, window), target, check)
}

/// What every result ID of a window starts with: the parts the results share, each followed by
/// the separator.
///
/// # Arguments
///
/// * `pipeline` - name of the pipeline.
/// * `window` - the records covered; its stream, lane and positions are used.
fn id_prefix(pipeline: &str, window: &Window) -> Sha256 {
    let mut prefix = String::with_capacity(64 + pipeline.len() + window.stream.len());
    // Writing to a `String` cannot fail.
    let _ = write!(
        prefix,
        "dqstream.result.v1\u{1f}{pipeline}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}",
        window.stream, window.lane, window.first_position, window.last_position
    );
    Sha256::new_with_prefix(prefix)
}

/// The ID of one result of a window.
///
/// # Arguments
///
/// * `prefix` - what the IDs of the window start with, from [`id_prefix`].
/// * `target` - the configured field.
/// * `check` - name of the check, not its kind.
fn id_of(prefix: &Sha256, target: &str, check: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = prefix
        .clone()
        .chain_update(target)
        .chain_update("\u{1f}")
        .chain_update(check)
        .finalize();
    let mut id = String::with_capacity(64);
    for byte in digest {
        id.push(char::from(HEX[usize::from(byte >> 4)]));
        id.push(char::from(HEX[usize::from(byte & 15)]));
    }
    id
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        time::{Duration, Instant},
    };

    use dqstream_sdk::{
        Check, CheckResult, CloseReason, Flow, Observation, Outcome, Record, RecordHandler,
        RecordVerdict, Severity, Status, Violation, Violations,
    };

    use super::{
        CheckSpec, Processor, TargetSpec, ViolationSettings, WindowLimits, parse_duration,
    };

    fn counted(records: u64) -> WindowLimits {
        WindowLimits {
            records: Some(records),
            ..WindowLimits::default()
        }
    }

    /// Counts the numbers it has seen; anything else breaks its rule.
    #[derive(Default)]
    struct Numbers(u32);

    impl Check for Numbers {
        fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
            if observation.value.as_f64().is_some() {
                self.0 += 1;
                RecordVerdict::Pass
            } else {
                RecordVerdict::Violation
            }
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

    /// Lists enough records for every window of these tests.
    fn lists_records() -> ViolationSettings {
        ViolationSettings {
            max_records: 10,
            ..ViolationSettings::default()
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
                    violations: lists_records(),
                    alert_after: None,
                    build: Box::new(|| Ok(Box::new(Numbers::default()))),
                })
                .collect(),
        }
    }

    fn processor(window_size: u64) -> Processor {
        with_limits(counted(window_size))
    }

    fn with_limits(limits: WindowLimits) -> Processor {
        Processor::new("p", "orders", limits, vec![target("amount", &["numbers"])])
            .expect("a valid configuration")
    }

    fn feed(processor: &mut Processor, lane: u32, position: u128, payload: &str) {
        let time = 1_000 * i64::try_from(position).expect("small");
        let record = Record::new(lane, position, Some(payload.as_bytes()));
        assert_eq!(
            processor.record(record.with_timestamp_ms(Some(time))),
            Flow::Continue
        );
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

    /// What a result lists when only positions are asked for.
    fn listed(count: u64, positions: &[u128]) -> Violations {
        Violations {
            count,
            records: positions
                .iter()
                .map(|&position| Violation {
                    position,
                    value: None,
                    truncated: false,
                })
                .collect(),
        }
    }

    #[test]
    fn names_the_records_that_broke_the_rule_of_each_check() {
        let mut targets = vec![target("a", &["all", "two"]), target("b", &["numbers"])];
        targets[0].checks[1].violations.max_records = 2;
        let mut processor =
            Processor::new("p", "s", counted(4), targets).expect("a valid configuration");
        for (position, payload) in (20..).zip([
            r#"{"a":null,"b":1}"#,
            r#"{"b":1}"#,
            "not json",
            r#"{"a":"x","b":1}"#,
        ]) {
            feed(&mut processor, 0, position, payload);
        }
        let violations: Vec<_> = processor
            .take_closed()
            .remove(0)
            .results
            .into_iter()
            .map(|result| result.violations)
            .collect();
        // A malformed record is not judged, and records beyond the limit are only counted.
        assert_eq!(
            violations,
            [
                Some(listed(3, &[20, 21, 23])),
                Some(listed(3, &[20, 21])),
                None,
            ]
        );
    }

    #[test]
    fn only_counts_the_records_unless_a_limit_is_set() {
        let mut targets = vec![target("a", &["x"])];
        targets[0].checks[0].violations = ViolationSettings::default();
        let mut processor =
            Processor::new("p", "s", counted(2), targets).expect("a valid configuration");
        feed(&mut processor, 0, 0, "{}");
        feed(&mut processor, 0, 1, "{}");
        assert_eq!(only_result(&mut processor).violations, Some(listed(2, &[])));
    }

    #[test]
    fn a_window_keeps_no_violation_of_the_one_before_it_or_of_a_rewound_one() {
        let mut processor = processor(3);
        // The window closes, the next one is rewound after a record that broke the rule.
        for position in 0..3 {
            feed(&mut processor, 0, position, "{}");
        }
        assert_eq!(
            only_result(&mut processor).violations,
            Some(listed(3, &[0, 1, 2]))
        );

        feed(&mut processor, 0, 3, "{}");
        for position in 3..6 {
            let payload = if position == 4 {
                "{}"
            } else {
                r#"{"amount":1}"#
            };
            feed(&mut processor, 0, position, payload);
        }
        assert_eq!(
            only_result(&mut processor).violations,
            Some(listed(1, &[4]))
        );

        for position in 6..9 {
            feed(&mut processor, 0, position, r#"{"amount":1}"#);
        }
        assert_eq!(only_result(&mut processor).violations, None);
    }

    #[test]
    fn refuses_a_violation_limit_that_could_make_a_result_too_large() {
        let mut targets = vec![target("a", &["x"])];
        targets[0].checks[0].violations.max_records = crate::MAX_VIOLATION_RECORDS + 1;
        let error = Processor::new("p", "s", counted(1), targets)
            .map(|_| ())
            .expect_err("a refusal")
            .to_string();
        assert!(
            error.contains("field 'a', check 'x'") && error.contains("max_records"),
            "{error}"
        );
    }

    #[test]
    fn a_revoked_lane_loses_its_windows_and_comes_back_with_a_new_one() {
        let mut processor = with_limits(WindowLimits {
            records: Some(2),
            duration: None,
            idle: Some(Duration::from_secs(10)),
        });
        // Lane 0 has a completed window and an open one, lane 1 the same.
        for lane in [0, 1] {
            for position in 0..3 {
                feed(&mut processor, lane, position, r#"{"amount":1}"#);
            }
        }
        processor.revoked(&[0]);
        assert_eq!(processor.open_records(), 1);
        assert_eq!(only_result(&mut processor).window.lane, 1);

        // Nothing is left of it that could be closed for being idle.
        let start = Instant::now();
        processor.revoked(&[1]);
        for seconds in [0, 5, 60] {
            processor.close_idle(start + Duration::from_secs(seconds));
        }
        assert_eq!(processor.take_closed(), []);

        // Read further on than before, so only the revocation says that this is a new window.
        for position in [7, 8] {
            feed(&mut processor, 0, position, r#"{"amount":1}"#);
        }
        let result = only_result(&mut processor);
        assert_eq!(
            (result.window.first_position, result.window.record_count),
            (7, 2)
        );
        assert_eq!(result.observed, Some(2.0));
    }

    /// Fails a window with a record that is not a number, and cannot decide one without any
    /// record it can read.
    #[derive(Default)]
    struct Strict {
        seen: u32,
        broken: bool,
    }

    impl Check for Strict {
        fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
            self.seen += 1;
            self.broken |= observation.value.as_f64().is_none();
            RecordVerdict::Pass
        }

        fn finish(&mut self) -> Outcome {
            let Self { seen, broken } = std::mem::take(self);
            let status = match (seen, broken) {
                (0, _) => Status::Error,
                (_, true) => Status::Failed,
                (_, false) => Status::Passed,
            };
            Outcome {
                status,
                severity: Severity::Info,
                observed: None,
                threshold: None,
                message: String::new(),
                details: serde_json::Map::new(),
            }
        }
    }

    /// Windows of two records of the field `a`, with one check for each of the given settings.
    fn alerting(checks: &[(&str, Option<u32>)], limits: WindowLimits) -> Processor {
        let mut field = target("a", &[]);
        field.checks = checks
            .iter()
            .map(|&(name, after)| CheckSpec {
                name: name.into(),
                kind: "strict".into(),
                violations: ViolationSettings::default(),
                alert_after: after.and_then(NonZeroU32::new),
                build: Box::new(|| Ok(Box::new(Strict::default()))),
            })
            .collect();
        Processor::new("p", "s", limits, vec![field]).expect("a valid configuration")
    }

    const GOOD: &str = r#"{"a":1}"#;
    const BAD: &str = "{}";

    /// Feeds a window of two records for each payload, the first one at `from`.
    fn feed_windows(processor: &mut Processor, lane: u32, from: u128, payloads: &[&str]) {
        for (position, payload) in (from..).zip(payloads.iter().flat_map(|p| [p, p])) {
            feed(processor, lane, position, payload);
        }
    }

    /// The failing windows in a row and whether it alerts, of the first check of every window
    /// closed since the last look.
    fn alerts(processor: &mut Processor) -> Vec<(u32, bool)> {
        processor
            .take_closed()
            .into_iter()
            .map(|window| {
                let alert = window.results[0].alert.expect("a counted check");
                (alert.consecutive_failures, alert.firing)
            })
            .collect()
    }

    #[test]
    fn alerts_from_the_nth_failing_window_in_a_row_until_one_passes() {
        let mut processor = alerting(&[("x", Some(3))], counted(2));
        feed_windows(
            &mut processor,
            0,
            0,
            &[BAD, BAD, "not json", BAD, "not json", BAD, GOOD, BAD],
        );
        assert_eq!(
            alerts(&mut processor),
            [
                (1, false),
                (2, false),
                // The check could not decide: the row is as long as before, and alerts or not
                // as it did.
                (2, false),
                (3, true),
                (3, true),
                (4, true),
                (0, false),
                (1, false),
            ]
        );
    }

    #[test]
    fn counts_each_lane_and_check_on_its_own_and_only_where_asked() {
        let mut processor = alerting(&[("x", Some(2)), ("y", None)], counted(2));
        feed_windows(&mut processor, 0, 0, &[BAD]);
        feed_windows(&mut processor, 1, 0, &[BAD]);
        feed_windows(&mut processor, 0, 2, &[BAD]);

        let closed = processor.take_closed();
        let counted: Vec<_> = closed
            .iter()
            .map(|window| {
                assert_eq!(window.results[1].alert, None);
                let alert = window.results[0].alert.expect("a counted check");
                (window.lane, alert.consecutive_failures)
            })
            .collect();
        assert_eq!(counted, [(0, 1), (1, 1), (0, 2)]);
        let saved: Vec<_> = processor
            .alert_counters()
            .into_iter()
            .map(|counter| (counter.lane, counter.check))
            .collect();
        assert_eq!(saved, [(0, "x".to_string()), (1, "x".to_string())]);
    }

    #[test]
    fn a_window_that_is_read_again_counts_once() {
        let mut processor = alerting(&[("x", Some(2))], counted(2));
        let payloads = [BAD, GOOD, BAD, BAD];
        feed_windows(&mut processor, 0, 0, &payloads);
        let first = alerts(&mut processor);

        // The whole lane is rewound.
        feed_windows(&mut processor, 0, 0, &payloads);
        assert_eq!(alerts(&mut processor), first);

        // Only the last two windows are.
        feed_windows(&mut processor, 0, 4, &[BAD, BAD]);
        assert_eq!(alerts(&mut processor), first[2..]);
    }

    #[test]
    fn a_lane_rewound_behind_what_is_committed_starts_from_zero() {
        let mut processor = alerting(&[("x", Some(2))], counted(2));
        for from in [0, 2, 4] {
            feed_windows(&mut processor, 0, from, &[BAD]);
            processor.committed(0, from + 1);
        }
        processor.take_closed();

        feed_windows(&mut processor, 0, 0, &[BAD, BAD]);
        assert_eq!(alerts(&mut processor), [(1, false), (2, true)]);
    }

    #[test]
    fn a_lane_that_was_taken_away_counts_its_windows_once_when_it_comes_back() {
        let mut processor = alerting(&[("x", Some(2))], counted(2));
        feed_windows(&mut processor, 0, 0, &[BAD]);
        processor.take_closed();
        processor.committed(0, 1);
        // Counted, but taken away before it could be published, and half of the next one.
        feed_windows(&mut processor, 0, 2, &[BAD]);
        feed(&mut processor, 0, 4, BAD);
        processor.revoked(&[0]);
        assert_eq!(alerts(&mut processor), []);

        feed_windows(&mut processor, 0, 2, &[BAD]);
        assert_eq!(alerts(&mut processor), [(2, true)]);
    }

    #[test]
    fn a_lane_that_comes_back_further_on_starts_from_zero() {
        let mut processor = alerting(&[("x", Some(3)), ("y", Some(3))], counted(2));
        feed_windows(&mut processor, 0, 0, &[BAD, BAD]);
        feed_windows(&mut processor, 1, 0, &[BAD, BAD]);
        processor.take_closed();
        processor.committed(0, 3);
        processor.revoked(&[0]);

        // Somebody else read on to position 8, whatever was there.
        feed_windows(&mut processor, 0, 8, &[BAD, BAD]);
        let closed = processor.take_closed();
        let counted: Vec<Vec<u32>> = closed
            .iter()
            .map(|window| {
                window
                    .results
                    .iter()
                    .map(|result| result.alert.expect("counted").consecutive_failures)
                    .collect()
            })
            .collect();
        assert_eq!(counted, [[1, 1], [2, 2]]);

        // The lane that was read all along goes on, also over positions no record has.
        feed_windows(&mut processor, 1, 7, &[BAD]);
        assert_eq!(alerts(&mut processor), [(3, true)]);
    }

    #[test]
    fn after_a_restart_further_on_the_count_starts_from_zero() {
        let checks = [("x", Some(2))];
        let mut before = alerting(&checks, counted(2));
        feed_windows(&mut before, 0, 0, &[BAD, BAD]);

        // One position further than where the last counted window ended is already too far.
        for from in [5, 100] {
            let mut after = alerting(&checks, counted(2));
            after.restore_alert_counters(before.alert_counters());
            feed_windows(&mut after, 0, from, &[BAD, BAD]);
            assert_eq!(alerts(&mut after), [(1, false), (2, true)], "{from}");
        }
    }

    #[test]
    fn a_replay_with_other_idle_windows_does_not_count_records_twice() {
        let limits = WindowLimits {
            records: Some(2),
            duration: None,
            idle: Some(Duration::from_secs(10)),
        };
        let mut processor = alerting(&[("x", Some(2))], limits);
        // The lane was quiet after one record, which closed it on its own.
        feed(&mut processor, 0, 0, BAD);
        let start = Instant::now();
        for seconds in [0, 1, 20] {
            processor.close_idle(start + Duration::from_secs(seconds));
        }
        assert_eq!(alerts(&mut processor), [(1, false)]);

        // Read again, there is a second record right behind it.
        feed_windows(&mut processor, 0, 0, &[BAD]);
        assert_eq!(alerts(&mut processor), [(1, false)]);
    }

    #[test]
    fn counting_goes_on_after_a_restart() {
        let checks = [("x", Some(3)), ("y", Some(3))];
        let mut before = alerting(&checks, counted(2));
        feed_windows(&mut before, 0, 0, &[BAD, BAD]);
        let saved = before.alert_counters();

        let mut after = alerting(&checks, counted(2));
        after.restore_alert_counters(saved.clone());
        assert_eq!(after.alert_counters(), saved);
        feed_windows(&mut after, 0, 4, &[BAD]);
        assert_eq!(alerts(&mut after), [(3, true)]);

        // A check that is gone, or no longer counts, leaves nothing behind.
        let mut changed = alerting(&[("x", None), ("z", Some(3))], counted(2));
        changed.restore_alert_counters(saved);
        assert_eq!(changed.alert_counters(), []);
    }

    #[test]
    fn counts_what_could_not_be_read_for_each_field() {
        let targets = vec![target("a", &["numbers"]), target("b", &["numbers"])];
        let mut processor =
            Processor::new("p", "s", counted(4), targets).expect("a valid configuration");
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
            counted(1000),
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
    fn result_ids_of_unusual_names_and_positions_are_pinned() {
        let window = |stream: &str, lane, first, last| dqstream_sdk::Window {
            stream: stream.into(),
            lane,
            first_position: first,
            last_position: last,
            record_count: 1,
            start_time: None,
            end_time: None,
            close_reason: CloseReason::Count,
        };
        for (id, pipeline, window, target, check) in [
            (
                "c9aebfa27bee1da30b87856a1a0ac030f21395624959be8485a969b4296d18cf",
                "p é",
                window("s/1", u32::MAX, 0, u128::MAX),
                "a.b",
                "c d",
            ),
            (
                "8b29e05fafbcdb84c7156d48597bfeeccf315cbf06266de24d4602b3a79147e0",
                "p",
                window("", 7, 5, 5),
                "x",
                "y",
            ),
        ] {
            assert_eq!(super::result_id(pipeline, &window, target, check), id);
        }
    }

    /// Time per record when windows are small, so that closing them is most of the work. Run it
    /// with `cargo test --release -p dqstream_processor -- --ignored close_speed --nocapture`.
    #[test]
    #[ignore = "a measurement, not a test"]
    fn close_speed() {
        const RECORDS: u32 = 1_000_000;
        let payload = r#"{"f0":1,"f1":2,"f2":3,"f3":4,"f4":5}"#;
        let mut nanos = Vec::new();
        for _ in 0..7 {
            let targets = (0..5)
                .map(|n| target(&format!("f{n}"), &["a", "b", "c", "d"]))
                .collect();
            let mut processor =
                Processor::new("bench", "orders", counted(10), targets).expect("a configuration");
            let started = Instant::now();
            for number in 0..RECORDS {
                feed(&mut processor, number % 3, u128::from(number), payload);
                if number % 100 == 99 {
                    std::hint::black_box(processor.take_closed());
                }
            }
            nanos.push(started.elapsed().as_secs_f64() * 1e9 / f64::from(RECORDS));
        }
        nanos.sort_by(f64::total_cmp);
        println!(
            "windows of 10, 20 results each: {:.0} ns per record (runs: {:.0} to {:.0})",
            nanos[3], nanos[0], nanos[6]
        );
    }

    /// Windows of `records` records that may also end after 10 seconds of record time.
    fn timed(records: u64) -> WindowLimits {
        WindowLimits {
            duration: Some(Duration::from_secs(10)),
            ..counted(records)
        }
    }

    #[test]
    fn a_time_window_ends_before_the_first_record_beyond_it() {
        let mut processor = with_limits(timed(100));
        // The time of a record is its position in seconds; 3 is late and stays in the window.
        for position in [5, 6, 14] {
            feed(&mut processor, 0, position, r#"{"amount":1}"#);
        }
        assert_eq!(processor.take_closed(), []);

        feed(&mut processor, 0, 15, r#"{"amount":1}"#);
        let result = only_result(&mut processor);
        assert_eq!(result.window.close_reason, CloseReason::Duration);
        assert_eq!(
            (result.window.first_position, result.window.last_position),
            (5, 14)
        );
        assert_eq!(processor.open_records(), 1);
    }

    #[test]
    fn reading_again_after_a_commit_gives_the_same_time_windows() {
        let results = |from: u128| {
            let mut processor = with_limits(timed(100));
            for position in (from..60).step_by(3) {
                feed(&mut processor, 0, position, r#"{"amount":1}"#);
            }
            processor.take_closed()
        };

        let all = results(0);
        assert!(all.len() > 2);
        // Restart after each window in turn.
        for (index, window) in all.iter().enumerate() {
            assert_eq!(results(window.last_position + 3), all[index + 1..]);
        }
    }

    #[test]
    fn a_record_dated_ahead_holds_a_window_open_for_no_more_than_its_size() {
        let mut processor = with_limits(timed(5));
        for position in 0..13_u32 {
            // The fourth record is dated far ahead, the others a second after each other.
            let seconds = if position == 3 {
                1_000_000
            } else {
                i64::from(position)
            };
            let record = Record::new(0, position.into(), Some(b"{}"));
            assert_eq!(
                processor.record(record.with_timestamp_ms(Some(1_000 * seconds))),
                Flow::Continue
            );
        }
        let windows: Vec<_> = processor
            .take_closed()
            .iter()
            .map(|closed| {
                let window = &closed.results[0].window;
                (
                    window.first_position,
                    window.last_position,
                    window.close_reason,
                )
            })
            .collect();
        // It ends the window before it, and its own ends with the size instead of the duration.
        assert_eq!(
            windows,
            [
                (0, 2, CloseReason::Duration),
                (3, 7, CloseReason::Count),
                (8, 12, CloseReason::Count),
            ]
        );
    }

    #[test]
    fn records_without_a_time_do_not_end_a_time_window() {
        let mut processor = with_limits(WindowLimits {
            records: Some(3),
            duration: Some(Duration::from_secs(1)),
            idle: None,
        });
        for position in 0..3 {
            assert_eq!(
                processor.record(Record::new(0, position, Some(b"{}"))),
                Flow::Continue
            );
        }
        assert_eq!(
            only_result(&mut processor).window.close_reason,
            CloseReason::Count
        );
    }

    #[test]
    fn a_record_without_a_payload_counts_as_malformed() {
        let mut processor = processor(2);
        feed(&mut processor, 0, 0, r#"{"amount":1}"#);
        assert_eq!(processor.record(Record::new(0, 1, None)), Flow::Continue);
        let records = only_result(&mut processor).records;
        assert_eq!((records.evaluated, records.malformed), (1, 1));
    }

    #[test]
    fn a_quiet_lane_closes_and_a_busy_one_does_not() {
        let mut processor = with_limits(WindowLimits {
            records: Some(100),
            duration: None,
            idle: Some(Duration::from_secs(10)),
        });
        let start = Instant::now();
        let later = |seconds| start + Duration::from_secs(seconds);
        feed(&mut processor, 0, 0, "{}");
        feed(&mut processor, 1, 0, "{}");

        processor.close_idle(later(0));
        for second in [5_u32, 10, 15] {
            feed(&mut processor, 1, u128::from(second), "{}");
            processor.close_idle(later(u64::from(second)));
        }

        // Lane 0 was first found quiet at 5 seconds, and closed 10 seconds after that.
        let result = only_result(&mut processor);
        assert_eq!(result.window.lane, 0);
        assert_eq!(result.window.close_reason, CloseReason::Idle);
        assert_eq!(processor.open_records(), 4);
    }

    #[test]
    fn the_idle_clock_can_start_again() {
        let mut processor = with_limits(WindowLimits {
            records: Some(100),
            duration: None,
            idle: Some(Duration::from_secs(10)),
        });
        let start = Instant::now();
        feed(&mut processor, 0, 0, "{}");
        processor.close_idle(start);
        processor.close_idle(start + Duration::from_secs(1));
        processor.restart_idle_clocks();
        processor.close_idle(start + Duration::from_mins(1));
        assert_eq!(processor.take_closed(), []);
    }

    #[test]
    fn reads_durations() {
        assert_eq!(parse_duration("30s").ok(), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("1h 30m").ok(), Some(Duration::from_mins(90)));
        for wrong in ["", "30", "-5s", "0s", "soon"] {
            assert!(parse_duration(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn refuses_configurations_that_would_check_nothing() {
        let never_closes = WindowLimits::default();
        let duration_alone = WindowLimits {
            duration: Some(Duration::from_secs(10)),
            ..WindowLimits::default()
        };
        let no_checks = vec![target("amount", &[])];
        let mut bad_rule = vec![target("amount", &["x"])];
        bad_rule[0].path = "amount".into();
        for (limits, targets, expected) in [
            (counted(1), Vec::new(), "targets"),
            (counted(1), no_checks, "field 'amount' has no checks"),
            (counted(1), bad_rule, "field 'amount'"),
            (counted(0), vec![target("a", &["x"])], "window_size"),
            (never_closes, vec![target("a", &["x"])], "needs window_size"),
            (
                duration_alone,
                vec![target("a", &["x"])],
                "window_duration needs window_size",
            ),
        ] {
            let error = Processor::new("p", "s", limits, targets)
                .map(|_| ())
                .expect_err("a refusal")
                .to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn refuses_names_that_would_make_ids_ambiguous() {
        for targets in [
            vec![target("a", &["x", "x"])],
            vec![target("a", &["x"]), target("a", &["y"])],
            vec![target("a", &["x\u{1f}y"])],
        ] {
            assert!(Processor::new("p", "s", counted(1), targets).is_err());
        }
    }
}
