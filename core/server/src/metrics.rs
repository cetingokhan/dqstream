// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Counts and last values of every pipeline, served in the Prometheus text format on `/metrics`.
//!
//! A pipeline adds the results of a batch under one short lock, after its required sinks have
//! stored them. A scrape copies the numbers under the same lock and writes the text without it,
//! so a slow or absent scraper never holds up reading, publishing or committing. The series are
//! listed in `docs/running.md`.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dqstream_sdk::{CheckResult, Status};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::Instant,
};

use crate::{
    config::Publish,
    health::{Health, State},
};

/// Most scrapes answered at the same time. Each can hold one copy of the response text.
const CONNECTIONS: usize = 4;

/// Most bytes kept of a request: its first line. The headers after it are read and not kept.
const REQUEST_LINE: usize = 1024;

/// The most bytes of a request that are read; one with more gets no answer.
const REQUEST: usize = 16 * 1024;

/// How long a client may take to send its request and take the answer.
const PATIENCE: Duration = Duration::from_secs(5);

/// The longest the response text is used before it is written again.
const REFRESH: Duration = Duration::from_secs(1);

/// The `Content-Type` of the Prometheus text format.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The series of one name: the name, its type and what it says, in the order they are written.
const FAMILIES: [(&str, &str, &str); 15] = [
    (
        "dqstream_build_info",
        "gauge",
        "The version of DQStream that is running.",
    ),
    (
        "dqstream_windows_total",
        "counter",
        "Windows whose results were stored.",
    ),
    (
        "dqstream_records_total",
        "counter",
        "Records of the windows whose results were stored.",
    ),
    (
        "dqstream_malformed_records_total",
        "counter",
        "Records of those windows that could not be read.",
    ),
    (
        "dqstream_check_results_total",
        "counter",
        "Stored results of a check, by status.",
    ),
    (
        "dqstream_check_violations_total",
        "counter",
        "Records that broke the rule of a check that judges single records.",
    ),
    (
        "dqstream_check_failed",
        "gauge",
        "Whether the last stored window of a lane failed (1) or passed (0); absent after an error.",
    ),
    (
        "dqstream_check_observed",
        "gauge",
        "What a check measured in the last stored window of a lane.",
    ),
    (
        "dqstream_check_threshold",
        "gauge",
        "The limit a check last compared with.",
    ),
    (
        "dqstream_check_alert_firing",
        "gauge",
        "Whether a check with alert_after alerts on a lane (1) or not (0).",
    ),
    (
        "dqstream_last_result_timestamp_seconds",
        "gauge",
        "When results of a lane were last stored, in seconds since 1970.",
    ),
    (
        "dqstream_pipeline_state",
        "gauge",
        "1 for the state a pipeline is in, 0 for the others.",
    ),
    (
        "dqstream_sink_failures_total",
        "counter",
        "Failed attempts to give results to a sink or a notifier.",
    ),
    (
        "dqstream_sink_dropped_results_total",
        "counter",
        "Results an optional sink or a notifier asked for and did not get.",
    ),
    (
        "dqstream_pipeline_restarts_total",
        "counter",
        "Times a pipeline that had stopped was started again.",
    ),
];

/// The states a pipeline can be in, as `/readyz` names them.
const STATES: [(State, &str); 3] = [
    (State::Running, "running"),
    (State::Retrying, "retrying"),
    (State::Stopped, "stopped"),
];

/// The statuses of a result, as the results name them.
const STATUSES: [&str; 3] = ["passed", "failed", "error"];

/// Room for one line of the text besides the labels of its series: the name, one more label such
/// as a lane or a status, the value and the punctuation.
const LINE: u64 = 96;

/// Copies of the response text that are counted besides one for each connection.
const COPIES: u64 = 5;

/// Room for what a lane takes in the map of lanes besides its values.
const NODE: u64 = 64;

/// The labels of one configured check.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckShape {
    /// The field or record, as results name it.
    target: String,
    /// The name of the check, as results name it.
    check: String,
    /// `pipeline`, `target` and `check` as the text writes them, escaped.
    labels: String,
}

/// The labels of one sink or notifier.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SinkShape {
    /// `pipeline` and `sink` as the text writes them, escaped.
    labels: String,
    /// Which results it asked for; everything it is offered, for a notifier.
    publish: Publish,
}

/// Which series a pipeline has: built once from its settings, so that nothing is formatted
/// while it runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shape {
    /// Name of the pipeline.
    name: String,
    /// `pipeline` as the text writes it, escaped.
    labels: String,
    /// The checks in the order their results arrive: those of fields, then those of records.
    checks: Vec<CheckShape>,
    /// The required sinks, then the optional sinks and the notifiers.
    sinks: Vec<SinkShape>,
    /// How many of `sinks` are required; the others are fed from queues.
    required: usize,
}

impl Shape {
    /// Starts the series of a pipeline, without checks or sinks.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - its name.
    pub(crate) fn new(pipeline: &str) -> Self {
        let mut labels = String::from("pipeline=\"");
        escape(&mut labels, pipeline);
        labels.push('"');
        Self {
            name: pipeline.to_string(),
            labels,
            checks: Vec::new(),
            sinks: Vec::new(),
            required: 0,
        }
    }

    /// Adds a check. They have to be added in the order their results arrive.
    ///
    /// # Arguments
    ///
    /// * `target` - the field or record it looks at.
    /// * `check` - its name.
    pub(crate) fn check(&mut self, target: &str, check: &str) {
        let mut labels = self.labels.clone();
        labels.push_str(",target=\"");
        escape(&mut labels, target);
        labels.push_str("\",check=\"");
        escape(&mut labels, check);
        labels.push('"');
        self.checks.push(CheckShape {
            target: target.to_string(),
            check: check.to_string(),
            labels,
        });
    }

    /// Adds a sink or a notifier. The required sinks have to be added first, in the order the
    /// pipeline tries them, then the others in the order they are started.
    ///
    /// # Arguments
    ///
    /// * `place` - where the pipeline file lists it, such as `sinks[1]` or `notifiers[0]`.
    /// * `publish` - which results it asked for.
    /// * `required` - whether the pipeline waits for it.
    pub(crate) fn sink(&mut self, place: &str, publish: Publish, required: bool) {
        let mut labels = self.labels.clone();
        labels.push_str(",sink=\"");
        escape(&mut labels, place);
        labels.push('"');
        self.sinks.push(SinkShape { labels, publish });
        if required {
            self.required += 1;
        }
    }

    /// The most bytes the series of the pipeline take while it reads `lanes` lanes: the numbers,
    /// their copy for a scrape, and every copy of the response text that can exist at once.
    ///
    /// # Arguments
    ///
    /// * `lanes` - how many lanes it reads.
    pub(crate) fn bytes(&self, lanes: usize) -> u64 {
        let lanes = lanes as u64;
        let line = |labels: &str| LINE + labels.len() as u64;
        let checks = self.checks.len() as u64;
        // What the text says of each name, once.
        let mut text: u64 = FAMILIES
            .iter()
            .map(|(name, kind, help)| 2 * name.len() as u64 + (kind.len() + help.len()) as u64 + 18)
            .sum();
        // The version of the program.
        text = text.saturating_add(LINE + 32);
        // Four counters and three states for the pipeline, and a time for each lane.
        text = text.saturating_add(line(&self.labels).saturating_mul(7 + lanes));
        for check in &self.checks {
            // Three statuses, the violations and the threshold; for each lane whether it
            // failed, what it measured and whether it alerts.
            text = text
                .saturating_add(line(&check.labels).saturating_mul(lanes.saturating_mul(3) + 5));
        }
        for (at, sink) in self.sinks.iter().enumerate() {
            // Failed attempts for each, and lost results for those that can lose any.
            let series = if at < self.required { 1 } else { 2 };
            text = text.saturating_add(series * line(&sink.labels));
        }
        let labels = self
            .checks
            .iter()
            .map(|check| (check.labels.len() + check.target.len() + check.check.len()) as u64)
            .chain(self.sinks.iter().map(|sink| sink.labels.len() as u64))
            .sum::<u64>()
            + (self.labels.len() + self.name.len()) as u64;
        let numbers = checks
            .saturating_mul(size_of::<CheckCounts>() as u64)
            .saturating_add(lanes.saturating_mul(
                NODE + (size_of::<Lane>() + size_of::<usize>() + size_of::<(u32, usize)>()) as u64
                    + checks * size_of::<LaneCheck>() as u64,
            ))
            .saturating_add((self.sinks.len() * size_of::<SinkCounts>()) as u64);
        // The text that is served, the one being written, which may have grown to more than
        // twice its size, its copy that is served next, and one older text for each connection.
        // The numbers with room they grew into, and their copy.
        text.saturating_mul(COPIES + CONNECTIONS as u64)
            .saturating_add(numbers.saturating_mul(3))
            .saturating_add(labels)
    }
}

/// Writes a label value as the text format wants it.
///
/// # Arguments
///
/// * `text` - gets the value.
/// * `value` - as configured.
fn escape(text: &mut String, value: &str) {
    for character in value.chars() {
        match character {
            '\\' => text.push_str("\\\\"),
            '"' => text.push_str("\\\""),
            '\n' => text.push_str("\\n"),
            other => text.push(other),
        }
    }
}

/// What was counted for one check, over all lanes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct CheckCounts {
    /// Results by status, in the order of [`STATUSES`].
    results: [u64; 3],
    /// Records that broke its rule.
    violations: u64,
    /// The limit of its last stored result, if that had one.
    threshold: Option<f64>,
}

/// The last stored window of one check in one lane.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct LaneCheck {
    /// Whether it failed; `None` if the check could not decide, or has no window yet.
    failed: Option<bool>,
    /// What it measured, if anything.
    observed: Option<f64>,
    /// Whether it alerts; `None` for a check without `alert_after`.
    firing: Option<bool>,
}

/// The last stored windows of one lane.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Lane {
    /// When its results were last stored, in milliseconds since 1970.
    stored_at: u64,
    /// Which run of [`Numbers::last`] holds its checks.
    slot: usize,
    /// The worker that stored them.
    worker: usize,
}

/// The numbers of one pipeline that change while it runs.
#[derive(Debug, Clone, Default, PartialEq)]
struct Numbers {
    /// Windows whose results were stored.
    windows: u64,
    /// Records of those windows.
    records: u64,
    /// Records of those windows that could not be read.
    malformed: u64,
    /// Times the pipeline was started again after it had stopped.
    restarts: u64,
    /// One for each check, in their order.
    checks: Vec<CheckCounts>,
    /// The lanes the pipeline holds and has stored a window of.
    lanes: BTreeMap<u32, Lane>,
    /// The last windows of every lane in one piece, so that a scrape copies them at once: for
    /// each slot one value for each check of the pipeline, in their order.
    last: Vec<LaneCheck>,
    /// Slots of lanes that were taken away, to be used again.
    free: Vec<usize>,
    /// Lanes that another worker has stored a window of, each with a worker that had it before
    /// and has not said yet that it lost it. What such a worker still stores is of before the
    /// move.
    lost: Vec<(u32, usize)>,
}

/// What was counted for one sink or notifier. Its tasks count too, so these are atomic.
#[derive(Debug, Default)]
struct SinkCounts {
    /// Attempts to give it results that failed.
    failures: AtomicU64,
    /// Results it asked for and did not get.
    dropped: AtomicU64,
}

/// The series of one pipeline. It outlives the runner, so that counters go on when a stopped
/// pipeline is started again.
#[derive(Debug)]
pub(crate) struct Meter {
    /// Which series there are.
    shape: Shape,
    /// What the pipeline adds to once per batch, and a scrape copies.
    numbers: Mutex<Numbers>,
    /// One for each sink of the shape.
    sinks: Vec<SinkCounts>,
}

impl Meter {
    /// Starts every counter at zero.
    ///
    /// # Arguments
    ///
    /// * `shape` - which series the pipeline has.
    fn new(shape: Shape) -> Self {
        let numbers = Numbers {
            checks: vec![CheckCounts::default(); shape.checks.len()],
            ..Numbers::default()
        };
        let sinks = shape.sinks.iter().map(|_| SinkCounts::default()).collect();
        Self {
            shape,
            numbers: Mutex::new(numbers),
            sinks,
        }
    }

    /// Adds the results of one batch, which the required sinks have stored: once per batch, and
    /// for each result a few additions and a comparison of two names. Nothing is done for a record.
    ///
    /// # Arguments
    ///
    /// * `worker` - the number of the worker whose results they are. The last values of a lane
    ///   are those of the worker that has it: what a worker stores that lost the lane to
    ///   another and has not noticed yet is counted, and describes no last window.
    /// * `results` - the results of whole windows, those of one window together and in the
    ///   order of the checks.
    pub(crate) fn add(&self, worker: usize, results: &[CheckResult]) {
        if results.is_empty() {
            return;
        }
        let stored_at = now();
        let shapes = &self.shape.checks;
        let mut numbers = self.numbers.lock().unwrap_or_else(PoisonError::into_inner);
        let Numbers {
            windows,
            records,
            malformed,
            checks,
            lanes,
            last,
            free,
            lost,
            restarts: _,
        } = &mut *numbers;
        // The window the last result was of, the place of the next check in it, and where the
        // last values of its lane are, so that the lane is looked up once for a window.
        let mut window = None;
        let mut next = 0;
        let mut held: Option<(u32, Option<usize>)> = None;
        for result in results {
            let of = (result.window.lane, result.window.first_position);
            let named = |shape: &CheckShape| {
                shape.check == result.check.name && shape.target == result.target
            };
            // Another window of the same lane and position follows when a record is read twice:
            // its results start again at the first check.
            let again = next != 0 && shapes.first().is_some_and(named);
            if window != Some(of) || again {
                window = Some(of);
                next = 0;
                *windows += 1;
                *records += result.window.record_count;
                *malformed += result.records.malformed;
            }
            // The processor gives one result for each check of a window, in the order of the
            // checks, so the place is known and the first comparison is the only one. The names
            // are compared so that a window that ever comes without one of its results is still
            // counted under the right names.
            let at = if shapes.get(next).is_some_and(named) {
                next
            } else if let Some(at) = shapes.iter().position(named) {
                at
            } else {
                continue;
            };
            next = at + 1;
            let Some(counts) = checks.get_mut(at) else {
                continue;
            };
            let status = match result.status {
                Status::Passed => 0,
                Status::Failed => 1,
                Status::Error => 2,
            };
            counts.results[status] += 1;
            counts.violations += result.violations.as_ref().map_or(0, |found| found.count);
            // A result that could not decide compared with nothing: the last limit stays.
            if result.threshold.is_some() {
                counts.threshold = result.threshold;
            }
            let slot = match held {
                Some((lane, slot)) if lane == result.window.lane => slot,
                _ => {
                    let slot = if lost.contains(&(result.window.lane, worker)) {
                        None
                    } else {
                        let lane = lanes.entry(result.window.lane).or_insert_with(|| {
                            let slot = free.pop().unwrap_or_else(|| {
                                let slot = last.len() / shapes.len();
                                last.resize(last.len() + shapes.len(), LaneCheck::default());
                                slot
                            });
                            Lane {
                                stored_at,
                                slot,
                                worker,
                            }
                        });
                        if lane.worker != worker {
                            // The lane moved: until the worker of before says that it lost the
                            // lane, what it stores is older than this.
                            lost.push((result.window.lane, lane.worker));
                            lane.worker = worker;
                        }
                        lane.stored_at = stored_at;
                        Some(lane.slot)
                    };
                    held = Some((result.window.lane, slot));
                    slot
                }
            };
            let Some(slot) = slot else {
                continue;
            };
            if let Some(last) = last.get_mut(slot * shapes.len() + at) {
                *last = LaneCheck {
                    failed: match result.status {
                        Status::Passed => Some(false),
                        Status::Failed => Some(true),
                        Status::Error => None,
                    },
                    observed: result.observed,
                    firing: result.alert.map(|alert| alert.firing),
                };
            }
        }
    }

    /// Removes the series of a lane that was taken away, unless another worker has stored a
    /// window of it since: then the lane only moved, and the series are of that worker.
    ///
    /// # Arguments
    ///
    /// * `worker` - the number of the worker that lost the lane.
    /// * `lane` - the lane.
    pub(crate) fn forget(&self, worker: usize, lane: u32) {
        let per = self.shape.checks.len();
        let mut numbers = self.numbers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = numbers.lost.iter().position(|of| *of == (lane, worker)) {
            numbers.lost.swap_remove(at);
            return;
        }
        if numbers
            .lanes
            .get(&lane)
            .is_none_or(|of| of.worker != worker)
        {
            return;
        }
        let Some(Lane { slot, .. }) = numbers.lanes.remove(&lane) else {
            return;
        };
        if numbers.lanes.is_empty() {
            // As when the pipeline stops: nothing describes a last window any more.
            numbers.last.clear();
            numbers.free.clear();
            for check in &mut numbers.checks {
                check.threshold = None;
            }
            return;
        }
        if let Some(checks) = numbers.last.get_mut(slot * per..(slot + 1) * per) {
            checks.fill(LaneCheck::default());
        }
        numbers.free.push(slot);
    }

    /// Removes what describes the last windows, when the pipeline stops: the series of every
    /// lane, and the thresholds. The counters stay.
    fn forget_all(&self) {
        let mut numbers = self.numbers.lock().unwrap_or_else(PoisonError::into_inner);
        numbers.lanes.clear();
        numbers.last.clear();
        numbers.free.clear();
        numbers.lost.clear();
        for check in &mut numbers.checks {
            check.threshold = None;
        }
    }

    /// Counts one failed attempt to give results to a sink.
    ///
    /// # Arguments
    ///
    /// * `sink` - its place among the sinks of the shape.
    pub(crate) fn failed(&self, sink: usize) {
        if let Some(counts) = self.sinks.get(sink) {
            counts.failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Counts the results of a batch that an optional sink or a notifier asked for and did not
    /// get. This looks at each result, and only when a batch is lost.
    ///
    /// # Arguments
    ///
    /// * `extra` - its place among the optional sinks and notifiers.
    /// * `lost` - the batch it was offered.
    pub(crate) fn dropped(&self, extra: usize, lost: &[CheckResult]) {
        let at = self.shape.required + extra;
        let (Some(shape), Some(counts)) = (self.shape.sinks.get(at), self.sinks.get(at)) else {
            return;
        };
        let asked = lost
            .iter()
            .filter(|result| shape.publish.includes(result.status))
            .count();
        counts.dropped.fetch_add(asked as u64, Ordering::Relaxed);
    }

    /// Counts one failed attempt to give results to an optional sink or a notifier.
    ///
    /// # Arguments
    ///
    /// * `extra` - its place among the optional sinks and notifiers.
    pub(crate) fn extra_failed(&self, extra: usize) {
        self.failed(self.shape.required + extra);
    }
}

/// Held by a running pipeline. Dropping it removes the series of its lanes, also when the task
/// of the pipeline ends by a panic.
#[derive(Debug)]
pub(crate) struct Metered(Arc<Meter>);

impl Metered {
    /// The series of the pipeline.
    pub(crate) fn meter(&self) -> &Arc<Meter> {
        &self.0
    }
}

impl Drop for Metered {
    fn drop(&mut self) {
        self.0.forget_all();
    }
}

/// A copy of one pipeline for a scrape: its numbers and, for each of its sinks, the failed
/// attempts and the results it did not get. The description of its series is shared, not copied.
type Copied = (Arc<Meter>, Numbers, Vec<(u64, u64)>);

/// The response text and when it was written.
#[derive(Debug, Default)]
struct Response {
    /// When `body` was written; `None` before the first scrape.
    written_at: Option<Instant>,
    /// The text, shared with the connections that are sending it.
    body: Arc<str>,
}

/// What the clones of a [`Metrics`] share.
#[derive(Debug, Default)]
struct Shared {
    /// The series of each pipeline, by its name.
    pipelines: Mutex<BTreeMap<String, Arc<Meter>>>,
    /// Where the state of each pipeline is read from.
    health: Health,
    /// The text of the last scrape. No pipeline ever takes this lock.
    response: tokio::sync::Mutex<Response>,
}

/// The series of every pipeline; clones share them.
#[derive(Debug, Clone, Default)]
pub(crate) struct Metrics {
    /// The series and the last response.
    shared: Arc<Shared>,
}

impl Metrics {
    /// Starts without any series.
    ///
    /// # Arguments
    ///
    /// * `health` - where the state of each pipeline is read from.
    #[must_use]
    pub(crate) fn new(health: Health) -> Self {
        Self {
            shared: Arc::new(Shared {
                health,
                ..Shared::default()
            }),
        }
    }

    /// The series of a pipeline: those it had before, if it ran before with the same checks and
    /// sinks, so that its counters go on.
    ///
    /// # Arguments
    ///
    /// * `shape` - which series the pipeline has.
    pub(crate) fn meter(&self, shape: Shape) -> Metered {
        let mut pipelines = self
            .shared
            .pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let meter = match pipelines.get(&shape.name) {
            Some(meter) if meter.shape == shape => {
                meter
                    .numbers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .restarts += 1;
                Arc::clone(meter)
            }
            _ => {
                let meter = Arc::new(Meter::new(shape));
                pipelines.insert(meter.shape.name.clone(), Arc::clone(&meter));
                meter
            }
        };
        Metered(meter)
    }

    /// The bytes the series of all pipelines hold now, without the response text, the copy of a
    /// scrape and what the map of lanes adds to each lane: for the test that compares them with what the memory budget counts.
    #[cfg(test)]
    fn held(&self) -> usize {
        let pipelines = self.snapshot();
        pipelines
            .iter()
            .map(|(meter, numbers, sinks)| {
                let shape = &meter.shape;
                let labels: usize = shape
                    .checks
                    .iter()
                    .map(|check| {
                        check.labels.capacity() + check.target.capacity() + check.check.capacity()
                    })
                    .chain(shape.sinks.iter().map(|sink| sink.labels.capacity()))
                    .sum();
                labels
                    + shape.labels.capacity()
                    + shape.name.capacity()
                    + numbers.checks.capacity() * size_of::<CheckCounts>()
                    + numbers.lanes.len() * size_of::<Lane>()
                    + numbers.last.capacity() * size_of::<LaneCheck>()
                    + numbers.free.capacity() * size_of::<usize>()
                    + numbers.lost.capacity() * size_of::<(u32, usize)>()
                    + sinks.len() * size_of::<SinkCounts>()
            })
            .sum()
    }

    /// Copies the numbers of every pipeline, each under its own lock and one after the other.
    fn snapshot(&self) -> Vec<Copied> {
        let meters: Vec<Arc<Meter>> = self
            .shared
            .pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        meters
            .iter()
            .map(|meter| {
                let numbers = meter
                    .numbers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                let sinks = meter
                    .sinks
                    .iter()
                    .map(|counts| {
                        (
                            counts.failures.load(Ordering::Relaxed),
                            counts.dropped.load(Ordering::Relaxed),
                        )
                    })
                    .collect();
                (Arc::clone(meter), numbers, sinks)
            })
            .collect()
    }

    /// Writes every series in the Prometheus text format. The numbers are copied first, so no
    /// lock that a pipeline takes is held while the text is written.
    ///
    /// # Arguments
    ///
    /// * `room` - bytes to make room for at once, such as the size of the last text.
    #[must_use]
    pub(crate) fn render(&self, room: usize) -> String {
        let pipelines = self.snapshot();
        let states = self.shared.health.states();
        let mut text = String::with_capacity(room);
        for (family, (name, kind, help)) in FAMILIES.iter().enumerate() {
            // Writing to a `String` cannot fail, here and below.
            let _ = writeln!(text, "# HELP {name} {help}\n# TYPE {name} {kind}");
            if family == 0 {
                let version = env!("CARGO_PKG_VERSION");
                let _ = writeln!(text, "{name}{{version=\"{version}\"}} 1");
            }
            if family == 11 {
                for (pipeline, state) in &states {
                    let mut labels = String::new();
                    escape(&mut labels, pipeline);
                    for (other, word) in STATES {
                        let is = u8::from(other == *state);
                        let _ = writeln!(
                            text,
                            "{name}{{pipeline=\"{labels}\",state=\"{word}\"}} {is}"
                        );
                    }
                }
            }
            for (meter, numbers, sinks) in &pipelines {
                write_family(&mut text, family, name, &meter.shape, numbers, sinks);
            }
        }
        text
    }

    /// The response text, written again if the last one is older than [`REFRESH`]. Only one
    /// caller writes it at a time; the others wait for that text.
    async fn body(&self) -> Arc<str> {
        let mut response = self.shared.response.lock().await;
        let fresh = response.written_at.is_some_and(|at| at.elapsed() < REFRESH);
        if !fresh {
            let room = response.body.len() + response.body.len() / 8 + 1024;
            // Off the threads the pipelines run on: writing many series takes a while. If that
            // fails, the last text is served again.
            let metrics = self.clone();
            if let Ok(text) = tokio::task::spawn_blocking(move || metrics.render(room)).await {
                response.body = text.into();
            }
            response.written_at = Some(Instant::now());
        }
        Arc::clone(&response.body)
    }

    /// Answers scrapes until the task is dropped.
    ///
    /// # Arguments
    ///
    /// * `listener` - bound to the address that is scraped.
    pub(crate) async fn serve(self, listener: TcpListener) {
        let free = Arc::new(Semaphore::new(CONNECTIONS));
        loop {
            let Ok(permit) = Arc::clone(&free).acquire_owned().await else {
                return;
            };
            match listener.accept().await {
                Ok((stream, _)) => {
                    let metrics = self.clone();
                    tokio::spawn(async move {
                        // A client that goes away or is too slow gets no answer.
                        let _ = tokio::time::timeout(PATIENCE, metrics.respond(stream)).await;
                        drop(permit);
                    });
                }
                // For example too many open files; do not spin.
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// Reads one request to the end of its headers and answers it.
    ///
    /// # Arguments
    ///
    /// * `stream` - a new connection; closed afterwards.
    async fn respond(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let mut line = [0; REQUEST_LINE];
        let mut length = 0;
        // How many line ends in a row were read last, carriage returns left out: two end the
        // headers.
        let mut ends = 0;
        let mut first = true;
        let mut taken = 0;
        let mut chunk = [0; REQUEST_LINE];
        while ends < 2 {
            let read = stream.read(&mut chunk).await?;
            taken += read;
            // Headers without an end are not read for as long as the client likes.
            if taken > REQUEST {
                return Ok(());
            }
            if read == 0 {
                break;
            }
            for byte in &chunk[..read] {
                match byte {
                    b'\n' => ends += 1,
                    b'\r' => {}
                    _ => ends = 0,
                }
                if first && length < REQUEST_LINE {
                    line[length] = *byte;
                    length += 1;
                }
                first &= *byte != b'\n';
                // What follows the headers in this read is a body, and is not looked at.
                if ends == 2 {
                    break;
                }
            }
        }
        let request = String::from_utf8_lossy(&line[..length]);
        let mut words = request.split_whitespace();
        let method = words.next().unwrap_or_default();
        let target = words.next().unwrap_or_default();
        let path = target.split('?').next().unwrap_or_default();

        let none: Arc<str> = Arc::from("");
        let (status, body) = if path != "/metrics" {
            ("404 Not Found", none)
        } else if method != "GET" {
            ("405 Method Not Allowed", none)
        } else {
            ("200 OK", self.body().await)
        };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        stream.shutdown().await?;
        // A body that is still on its way is taken until the client closes: closing with unread
        // data could cut off the response. No more of it than of any request.
        while taken <= REQUEST {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            taken += read;
        }
        Ok(())
    }
}

/// The time in milliseconds since 1970.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// Writes a number as the text format spells it.
///
/// # Arguments
///
/// * `text` - gets the number.
/// * `value` - any number, also one that is not finite.
fn number(text: &mut String, value: f64) {
    if value.is_nan() {
        text.push_str("NaN");
    } else if value == f64::INFINITY {
        text.push_str("+Inf");
    } else if value == f64::NEG_INFINITY {
        text.push_str("-Inf");
    } else if value != 0.0 && !(1e-5..1e16).contains(&value.abs()) {
        // Written out, a very large or small number would take hundreds of digits.
        let _ = write!(text, "{value:e}");
    } else {
        let _ = write!(text, "{value}");
    }
}

/// A yes or no as the number the text format has for it.
///
/// # Arguments
///
/// * `flag` - yes or no.
fn flag(flag: bool) -> f64 {
    f64::from(u8::from(flag))
}

/// Writes the series one pipeline has of one name.
///
/// # Arguments
///
/// * `text` - gets the lines.
/// * `family` - the place of the name in [`FAMILIES`].
/// * `name` - the name.
/// * `shape` - which series the pipeline has.
/// * `numbers` - a copy of its numbers.
/// * `sinks` - for each of its sinks, the failed attempts and the results it did not get.
fn write_family(
    text: &mut String,
    family: usize,
    name: &str,
    shape: &Shape,
    numbers: &Numbers,
    sinks: &[(u64, u64)],
) {
    let pipeline = &shape.labels;
    let checks = || shape.checks.iter().zip(&numbers.checks);
    // The last windows of each check in each lane, with one of their values if it is there.
    let mut lanes = |value: fn(&LaneCheck) -> Option<f64>| {
        for (at, check) in shape.checks.iter().enumerate() {
            for (lane, held) in &numbers.lanes {
                let last = numbers.last.get(held.slot * shape.checks.len() + at);
                if let Some(value) = last.and_then(value) {
                    let _ = write!(text, "{name}{{{},lane=\"{lane}\"}} ", check.labels);
                    number(text, value);
                    text.push('\n');
                }
            }
        }
    };
    match family {
        1 => {
            let _ = writeln!(text, "{name}{{{pipeline}}} {}", numbers.windows);
        }
        2 => {
            let _ = writeln!(text, "{name}{{{pipeline}}} {}", numbers.records);
        }
        3 => {
            let _ = writeln!(text, "{name}{{{pipeline}}} {}", numbers.malformed);
        }
        4 => {
            for (check, counts) in checks() {
                for (status, count) in STATUSES.iter().zip(counts.results) {
                    let _ = writeln!(
                        text,
                        "{name}{{{},status=\"{status}\"}} {count}",
                        check.labels
                    );
                }
            }
        }
        5 => {
            for (check, counts) in checks() {
                let _ = writeln!(text, "{name}{{{}}} {}", check.labels, counts.violations);
            }
        }
        6 => lanes(|last| last.failed.map(flag)),
        7 => lanes(|last| last.observed),
        8 => {
            for (check, counts) in checks() {
                if let Some(threshold) = counts.threshold {
                    let _ = write!(text, "{name}{{{}}} ", check.labels);
                    number(text, threshold);
                    text.push('\n');
                }
            }
        }
        9 => lanes(|last| last.firing.map(flag)),
        10 => {
            for (lane, last) in &numbers.lanes {
                let (seconds, millis) = (last.stored_at / 1000, last.stored_at % 1000);
                let _ = writeln!(
                    text,
                    "{name}{{{pipeline},lane=\"{lane}\"}} {seconds}.{millis:03}"
                );
            }
        }
        12 | 13 => {
            for (at, (sink, (failures, dropped))) in shape.sinks.iter().zip(sinks).enumerate() {
                // A required sink is tried until it has stored the results, so it loses none.
                if family == 13 && at < shape.required {
                    continue;
                }
                let count = if family == 12 { failures } else { dropped };
                let _ = writeln!(text, "{name}{{{}}} {count}", sink.labels);
            }
        }
        14 => {
            let _ = writeln!(text, "{name}{{{pipeline}}} {}", numbers.restarts);
        }
        // The version and the states are not those of one pipeline's series.
        _ => {}
    }
}

/// Whether both addresses can be listened on. Port 0 lets the system pick, so two of them never
/// meet.
///
/// # Arguments
///
/// * `one` - an address to listen on.
/// * `other` - another.
pub(crate) fn clash(one: std::net::SocketAddr, other: std::net::SocketAddr) -> bool {
    one.port() != 0
        && one.port() == other.port()
        && (one.ip() == other.ip() || one.ip().is_unspecified() || other.ip().is_unspecified())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dqstream_sdk::CheckResult;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::{Metrics, Shape, clash};
    use crate::{config::Publish, health::Health};

    /// A result of the window of `lane` that starts at `first`.
    fn result(target: &str, check: &str, lane: u32, first: u32, status: &str) -> CheckResult {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "id": format!("{target}-{check}-{lane}-{first}"),
            "pipeline": "orders",
            "window": { "stream": "orders", "lane": lane, "first_position": first.to_string(),
                        "last_position": (first + 9).to_string(), "record_count": 10,
                        "start_time": null, "end_time": null, "close_reason": "count" },
            "target": target,
            "check": { "name": check, "kind": "null_ratio" },
            "status": status,
            "severity": "info",
            "observed": 0.25,
            "threshold": 0.5,
            "records": { "evaluated": 9, "malformed": 1 },
            "message": "",
        }))
        .expect("a result")
    }

    /// One pipeline with two checks, a required sink and one that takes only failures.
    fn shape() -> Shape {
        let mut shape = Shape::new("orders");
        shape.check("amount", "null_ratio");
        shape.check("order", "rule");
        shape.sink("sinks[0]", Publish::All, true);
        shape.sink("sinks[1]", Publish::Failed, false);
        shape
    }

    /// The lines of the text that are not comments.
    fn samples(text: &str) -> Vec<&str> {
        text.lines().filter(|line| !line.starts_with('#')).collect()
    }

    #[test]
    fn counts_a_window_once_and_each_result_by_its_status() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered.meter().add(
            0,
            &[
                result("amount", "null_ratio", 0, 0, "passed"),
                result("order", "rule", 0, 0, "failed"),
                result("amount", "null_ratio", 0, 10, "error"),
                result("order", "rule", 0, 10, "passed"),
            ],
        );
        let text = metrics.render(0);
        let samples = samples(&text);
        for line in [
            r#"dqstream_windows_total{pipeline="orders"} 2"#,
            r#"dqstream_records_total{pipeline="orders"} 20"#,
            r#"dqstream_malformed_records_total{pipeline="orders"} 2"#,
            r#"dqstream_check_results_total{pipeline="orders",target="amount",check="null_ratio",status="passed"} 1"#,
            r#"dqstream_check_results_total{pipeline="orders",target="amount",check="null_ratio",status="error"} 1"#,
            r#"dqstream_check_results_total{pipeline="orders",target="order",check="rule",status="failed"} 1"#,
            r#"dqstream_check_failed{pipeline="orders",target="order",check="rule",lane="0"} 0"#,
            r#"dqstream_check_observed{pipeline="orders",target="order",check="rule",lane="0"} 0.25"#,
            r#"dqstream_check_threshold{pipeline="orders",target="amount",check="null_ratio"} 0.5"#,
            r#"dqstream_sink_failures_total{pipeline="orders",sink="sinks[0]"} 0"#,
            r#"dqstream_sink_dropped_results_total{pipeline="orders",sink="sinks[1]"} 0"#,
        ] {
            assert!(samples.contains(&line), "{line} is not in:\n{text}");
        }
        // The check that could not decide says neither that it failed nor that it passed.
        assert!(!text.contains(r#"dqstream_check_failed{pipeline="orders",target="amount""#));
        // No check has `alert_after`.
        assert!(
            samples
                .iter()
                .all(|line| !line.starts_with("dqstream_check_alert_firing"))
        );
    }

    #[test]
    fn finds_a_check_by_its_names_when_results_are_missing() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered
            .meter()
            .add(0, &[result("order", "rule", 3, 0, "failed")]);
        let text = metrics.render(0);
        assert!(text.contains(
            r#"dqstream_check_failed{pipeline="orders",target="order",check="rule",lane="3"} 1"#
        ));
        assert!(text.contains(
            r#"dqstream_check_results_total{pipeline="orders",target="amount",check="null_ratio",status="failed"} 0"#
        ));
    }

    #[test]
    fn a_lane_that_is_taken_away_loses_its_series_and_keeps_the_counters() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered.meter().add(
            0,
            &[
                result("amount", "null_ratio", 0, 0, "passed"),
                result("amount", "null_ratio", 1, 0, "passed"),
            ],
        );
        metered.meter().forget(0, 0);
        let text = metrics.render(0);
        assert!(!text.contains(r#"lane="0""#), "{text}");
        assert!(
            text.contains(r#"dqstream_last_result_timestamp_seconds{pipeline="orders",lane="1"}"#)
        );
        assert!(text.contains(r#"dqstream_windows_total{pipeline="orders"} 2"#));
    }

    /// What the pipeline says of the check `amount`/`null_ratio` in lane 0: whether it failed.
    fn failed_in_lane_0(metrics: &Metrics) -> Option<String> {
        let series = r#"dqstream_check_failed{pipeline="orders",target="amount",check="null_ratio",lane="0"} "#;
        let text = metrics.render(0);
        let (_, rest) = text.split_once(series)?;
        rest.lines().next().map(str::to_owned)
    }

    #[test]
    fn a_lane_that_moved_keeps_the_series_the_next_worker_wrote() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let meter = metered.meter();
        meter.add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        // The next worker stores a window before the one of before hears that it lost the lane.
        meter.add(1, &[result("amount", "null_ratio", 0, 10, "failed")]);
        meter.forget(0, 0);
        assert_eq!(failed_in_lane_0(&metrics).as_deref(), Some("1"));

        // And back: the worker of before has said that it lost the lane, so it has it again.
        meter.add(0, &[result("amount", "null_ratio", 0, 20, "passed")]);
        meter.forget(1, 0);
        assert_eq!(failed_in_lane_0(&metrics).as_deref(), Some("0"));

        // Only the worker that has the lane removes its series.
        meter.forget(1, 0);
        assert_eq!(failed_in_lane_0(&metrics).as_deref(), Some("0"));
        meter.forget(0, 0);
        assert_eq!(failed_in_lane_0(&metrics), None);
    }

    #[test]
    fn a_worker_that_lost_a_lane_counts_and_does_not_describe_it_any_more() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let meter = metered.meter();
        meter.add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        meter.add(1, &[result("amount", "null_ratio", 0, 10, "failed")]);
        // Not having heard of the loss yet, the worker of before stores an older window.
        meter.add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        assert_eq!(failed_in_lane_0(&metrics).as_deref(), Some("1"));
        let text = metrics.render(0);
        assert!(
            text.contains(r#"dqstream_windows_total{pipeline="orders"} 3"#),
            "{text}"
        );

        // When it hears, the lane is still that of the other worker.
        meter.forget(0, 0);
        assert_eq!(failed_in_lane_0(&metrics).as_deref(), Some("1"));
        meter.forget(1, 0);
        assert_eq!(failed_in_lane_0(&metrics), None);
    }

    #[test]
    fn gives_the_place_of_a_lane_that_was_taken_away_to_the_next_one() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered.meter().add(
            0,
            &[
                result("amount", "null_ratio", 0, 0, "failed"),
                result("amount", "null_ratio", 1, 0, "passed"),
            ],
        );
        metered.meter().forget(0, 0);
        metered
            .meter()
            .add(0, &[result("order", "rule", 2, 0, "failed")]);

        let text = metrics.render(0);
        let failed: Vec<&str> = samples(&text)
            .into_iter()
            .filter(|line| line.starts_with("dqstream_check_failed"))
            .collect();
        // Nothing of lane 0 is left for lane 2, which has no window of the first check yet.
        assert_eq!(
            failed,
            [
                r#"dqstream_check_failed{pipeline="orders",target="amount",check="null_ratio",lane="1"} 0"#,
                r#"dqstream_check_failed{pipeline="orders",target="order",check="rule",lane="2"} 1"#,
            ]
        );
    }

    #[test]
    fn counts_two_windows_that_begin_at_the_same_position() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let window = || {
            [
                result("amount", "null_ratio", 0, 7, "passed"),
                result("order", "rule", 0, 7, "passed"),
            ]
        };
        metered.meter().add(0, &[window(), window()].concat());

        let text = metrics.render(0);
        assert!(
            text.contains(r#"dqstream_windows_total{pipeline="orders"} 2"#),
            "{text}"
        );
        assert!(
            text.contains(r#"dqstream_records_total{pipeline="orders"} 20"#),
            "{text}"
        );
    }

    #[test]
    fn keeps_the_limit_when_a_result_could_not_decide() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let mut undecided = result("amount", "null_ratio", 1, 0, "error");
        undecided.threshold = None;
        metered.meter().add(
            0,
            &[result("amount", "null_ratio", 0, 0, "passed"), undecided],
        );

        let text = metrics.render(0);
        let limit =
            r#"dqstream_check_threshold{pipeline="orders",target="amount",check="null_ratio"} 0.5"#;
        assert!(text.contains(limit), "{text}");
    }

    #[test]
    fn counters_go_on_when_a_pipeline_is_started_again() {
        let metrics = Metrics::default();
        let first = metrics.meter(shape());
        first
            .meter()
            .add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        first.meter().failed(0);
        drop(first);
        let stopped = metrics.render(0);
        assert!(!stopped.contains("lane="), "{stopped}");
        assert!(!stopped.contains("dqstream_check_threshold{"), "{stopped}");

        assert!(stopped.contains(r#"dqstream_pipeline_restarts_total{pipeline="orders"} 0"#));

        let again = metrics.meter(shape());
        assert!(
            metrics
                .render(0)
                .contains(r#"dqstream_pipeline_restarts_total{pipeline="orders"} 1"#)
        );
        again
            .meter()
            .add(0, &[result("amount", "null_ratio", 0, 10, "passed")]);
        let text = metrics.render(0);
        assert!(
            text.contains(r#"dqstream_windows_total{pipeline="orders"} 2"#),
            "{text}"
        );
        assert!(
            text.contains(r#"dqstream_sink_failures_total{pipeline="orders",sink="sinks[0]"} 1"#)
        );
    }

    #[test]
    fn counts_as_dropped_only_what_the_sink_asked_for() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered.meter().dropped(
            0,
            &[
                result("amount", "null_ratio", 0, 0, "passed"),
                result("order", "rule", 0, 0, "failed"),
                result("order", "rule", 0, 10, "error"),
            ],
        );
        metered.meter().extra_failed(0);
        let text = metrics.render(0);
        assert!(text.contains(
            r#"dqstream_sink_dropped_results_total{pipeline="orders",sink="sinks[1]"} 1"#
        ));
        assert!(
            text.contains(r#"dqstream_sink_failures_total{pipeline="orders",sink="sinks[1]"} 1"#)
        );
    }

    #[test]
    fn writes_each_name_once_with_its_help_and_type_and_every_pipeline_under_it() {
        let health = Health::default();
        let _reporters = (health.reporter("orders"), health.reporter("pay \"x\" \\ y"));
        let metrics = Metrics::new(health);
        let _orders = metrics.meter(shape());
        let _payments = metrics.meter(Shape::new("pay \"x\" \\ y"));
        let text = metrics.render(0);
        for (name, kind, _) in super::FAMILIES {
            assert_eq!(
                text.matches(&format!("# TYPE {name} {kind}\n")).count(),
                1,
                "{name}"
            );
            assert_eq!(
                text.matches(&format!("# HELP {name} ")).count(),
                1,
                "{name}"
            );
        }
        assert!(text.ends_with('\n'));
        assert!(
            text.contains(r#"dqstream_windows_total{pipeline="pay \"x\" \\ y"} 0"#),
            "{text}"
        );
        assert!(text.contains(r#"dqstream_pipeline_state{pipeline="orders",state="running"} 1"#));
        assert!(text.contains(r#"dqstream_pipeline_state{pipeline="orders",state="stopped"} 0"#));
        assert!(text.contains(&format!(
            "dqstream_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        )));
    }

    #[test]
    fn spells_numbers_as_the_text_format_does() {
        let spelled = |value: f64| {
            let mut text = String::new();
            super::number(&mut text, value);
            text
        };
        assert_eq!(spelled(f64::INFINITY), "+Inf");
        assert_eq!(spelled(f64::NEG_INFINITY), "-Inf");
        assert_eq!(spelled(f64::NAN), "NaN");
        assert_eq!(spelled(0.0), "0");
        assert_eq!(spelled(0.0625), "0.0625");
        assert_eq!(spelled(-3.0), "-3");
        assert_eq!(spelled(1e300), "1e300");
        assert_eq!(spelled(2.5e-9), "2.5e-9");
    }

    #[test]
    fn the_estimate_covers_the_text_and_grows_with_the_lanes() {
        let metrics = Metrics::default();
        let shape = shape();
        let metered = metrics.meter(shape.clone());
        let lanes = 50;
        for lane in 0..lanes {
            metered.meter().add(
                0,
                &[
                    result("amount", "null_ratio", lane, 0, "failed"),
                    result("order", "rule", lane, 0, "failed"),
                ],
            );
        }
        let text = metrics.render(0);
        let counted = shape.bytes(lanes as usize);
        assert!(
            (text.len() as u64) * 9 <= counted,
            "{} of {counted}",
            text.len()
        );
        // The numbers are held twice while a scrape copies them.
        let numbers = metrics.held() as u64 + super::NODE * u64::from(lanes);
        assert!(
            text.len() as u64 * 9 + numbers * 2 <= counted,
            "{} and {numbers} of {counted}",
            text.len()
        );
        assert!(shape.bytes(1) < counted);
    }

    #[test]
    fn two_addresses_clash_only_on_the_same_port_that_is_not_zero() {
        let address = |text: &str| text.parse().expect("an address");
        assert!(clash(address("127.0.0.1:9000"), address("127.0.0.1:9000")));
        assert!(clash(address("0.0.0.0:9000"), address("127.0.0.1:9000")));
        assert!(clash(address("127.0.0.1:9000"), address("[::]:9000")));
        assert!(!clash(address("127.0.0.1:9000"), address("127.0.0.2:9000")));
        assert!(!clash(address("127.0.0.1:9000"), address("127.0.0.1:9001")));
        assert!(!clash(address("127.0.0.1:0"), address("127.0.0.1:0")));
    }

    /// Sends `request` and returns the whole answer.
    async fn ask(address: std::net::SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(address).await.expect("connected");
        stream.write_all(request.as_bytes()).await.expect("sent");
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("answered");
        response
    }

    #[tokio::test]
    async fn answers_a_scrape_whose_headers_are_long_and_refuses_other_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered
            .meter()
            .add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        tokio::spawn(metrics.clone().serve(listener));

        // More headers than the first read takes, as a scraper sends them.
        let headers = "X-Filler: 0123456789abcdef\r\n".repeat(200);
        let scrape = format!("GET /metrics HTTP/1.1\r\nHost: x\r\n{headers}\r\n");
        let response = ask(address, &scrape).await;
        let (head, body) = response.split_once("\r\n\r\n").expect("a head and a body");
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(
            head.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
            "{head}"
        );
        assert!(
            head.contains(&format!("Content-Length: {}", body.len())),
            "{head}"
        );
        assert!(
            body.contains(r#"dqstream_windows_total{pipeline="orders"} 1"#),
            "{body}"
        );

        let other = ask(address, "GET /livez HTTP/1.1\r\n\r\n").await;
        assert!(other.starts_with("HTTP/1.1 404 Not Found\r\n"), "{other}");
        let posted = ask(address, "POST /metrics HTTP/1.1\r\n\r\n").await;
        assert!(
            posted.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
            "{posted}"
        );
    }

    #[tokio::test]
    async fn answers_a_request_that_has_a_body_at_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        tokio::spawn(Metrics::default().serve(listener));

        // Headers and body in one write, as `curl -d` sends them, and a body of several reads.
        for body in ["a=1".to_owned(), "x".repeat(8 * 1024)] {
            let head = format!("Content-Length: {}\r\n\r\n{body}", body.len());
            for (request, status) in [
                ("POST /metrics", "405 Method Not Allowed"),
                ("GET /metrics", "200 OK"),
            ] {
                let request = format!("{request} HTTP/1.1\r\nHost: x\r\n{head}");
                let answered = tokio::time::timeout(super::PATIENCE / 2, ask(address, &request));
                let answer = answered.await.expect("answered at once");
                assert!(
                    answer.starts_with(&format!("HTTP/1.1 {status}\r\n")),
                    "{answer}"
                );
                let (head, text) = answer.split_once("\r\n\r\n").expect("a head and a body");
                assert!(
                    head.contains(&format!("Content-Length: {}", text.len())),
                    "cut off: {answer}"
                );
            }
        }
    }

    #[tokio::test]
    async fn gives_no_answer_to_a_request_whose_headers_do_not_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        tokio::spawn(Metrics::default().serve(listener));

        let mut stream = TcpStream::connect(address).await.expect("connected");
        let request = format!("GET /metrics HTTP/1.1\r\n{}", "X: y\r\n".repeat(4000));
        // The other side may close before everything is sent or read.
        let _ = stream.write_all(request.as_bytes()).await;
        let mut answer = Vec::new();
        // Closed because of its size, long before the time a client is given.
        let closed = tokio::time::timeout(super::PATIENCE / 2, stream.read_to_end(&mut answer));
        let _ = closed.await.expect("closed at once");
        assert_eq!(String::from_utf8_lossy(&answer), "");

        let next = ask(address, "GET /metrics HTTP/1.1\r\n\r\n").await;
        assert!(next.starts_with("HTTP/1.1 200 OK\r\n"), "{next}");
    }

    #[test]
    fn says_whether_a_check_alerts_only_if_it_counts_failures() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let alerting = |lane, firing: bool| {
            let mut value = serde_json::to_value(result("amount", "null_ratio", lane, 0, "failed"))
                .expect("JSON");
            value["alert"] = serde_json::json!({ "consecutive_failures": 2, "firing": firing });
            serde_json::from_value::<CheckResult>(value).expect("a result")
        };
        metered.meter().add(
            0,
            &[
                alerting(0, true),
                result("order", "rule", 0, 0, "failed"),
                alerting(1, false),
            ],
        );

        let text = metrics.render(0);
        let firing: Vec<&str> = samples(&text)
            .into_iter()
            .filter(|line| line.starts_with("dqstream_check_alert_firing"))
            .collect();
        assert_eq!(
            firing,
            [
                r#"dqstream_check_alert_firing{pipeline="orders",target="amount",check="null_ratio",lane="0"} 1"#,
                r#"dqstream_check_alert_firing{pipeline="orders",target="amount",check="null_ratio",lane="1"} 0"#,
            ]
        );
    }

    #[test]
    fn writes_a_measure_that_is_not_a_number_as_the_format_spells_it() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let mut endless = result("amount", "null_ratio", 0, 0, "failed");
        endless.observed = Some(f64::INFINITY);
        let mut unknown = result("order", "rule", 0, 0, "failed");
        unknown.observed = Some(f64::NAN);
        unknown.threshold = Some(f64::NEG_INFINITY);
        metered.meter().add(0, &[endless, unknown]);

        let text = metrics.render(0);
        for line in [
            r#"dqstream_check_observed{pipeline="orders",target="amount",check="null_ratio",lane="0"} +Inf"#,
            r#"dqstream_check_observed{pipeline="orders",target="order",check="rule",lane="0"} NaN"#,
            r#"dqstream_check_threshold{pipeline="orders",target="order",check="rule"} -Inf"#,
        ] {
            assert!(text.contains(line), "{line} is not in:\n{text}");
        }
    }

    #[test]
    fn the_limit_goes_with_the_last_lane() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        metered.meter().add(
            0,
            &[
                result("amount", "null_ratio", 0, 0, "passed"),
                result("amount", "null_ratio", 1, 0, "passed"),
            ],
        );
        metered.meter().forget(0, 0);
        assert!(metrics.render(0).contains("dqstream_check_threshold{"));
        metered.meter().forget(0, 1);
        assert!(!metrics.render(0).contains("dqstream_check_threshold{"));
    }

    #[test]
    fn counts_for_each_sink_under_the_place_it_has_in_the_file() {
        // As for a file that lists an optional sink, then a required one, and a notifier.
        let metrics = Metrics::default();
        let mut shape = Shape::new("orders");
        shape.check("amount", "null_ratio");
        shape.sink("sinks[1]", Publish::All, true);
        shape.sink("sinks[0]", Publish::Failed, false);
        shape.sink("notifiers[0]", Publish::All, false);
        let metered = metrics.meter(shape);
        let meter = metered.meter();
        meter.failed(0);
        meter.extra_failed(0);
        meter.extra_failed(0);
        meter.dropped(1, &[result("amount", "null_ratio", 0, 0, "passed")]);

        let text = metrics.render(0);
        for line in [
            r#"dqstream_sink_failures_total{pipeline="orders",sink="sinks[1]"} 1"#,
            r#"dqstream_sink_failures_total{pipeline="orders",sink="sinks[0]"} 2"#,
            r#"dqstream_sink_failures_total{pipeline="orders",sink="notifiers[0]"} 0"#,
            r#"dqstream_sink_dropped_results_total{pipeline="orders",sink="notifiers[0]"} 1"#,
            r#"dqstream_sink_dropped_results_total{pipeline="orders",sink="sinks[0]"} 0"#,
        ] {
            assert!(text.contains(line), "{line} is not in:\n{text}");
        }
        // The required sink cannot lose results, so it has no series for them.
        let required = r#"dqstream_sink_dropped_results_total{pipeline="orders",sink="sinks[1]"}"#;
        assert!(!text.contains(required), "{text}");
    }

    /// The series of a pipeline with 20 checks and 2 sinks that reads 100 lanes: 6,210.
    #[test]
    fn a_series_takes_about_as_much_as_the_documentation_says() {
        const LANES: u32 = 100;
        let metrics = Metrics::default();
        let mut shape = Shape::new("orders-quality");
        let checks: Vec<(String, String)> = (0..20)
            .map(|n| (format!("field_{n}"), "null_ratio".to_string()))
            .collect();
        for (target, check) in &checks {
            shape.check(target, check);
        }
        shape.sink("sinks[0]", Publish::All, true);
        shape.sink("sinks[1]", Publish::Failed, false);
        let metered = metrics.meter(shape.clone());
        for lane in 0..LANES {
            let window: Vec<CheckResult> = checks
                .iter()
                .map(|(target, check)| {
                    let mut value = serde_json::to_value(result(target, check, lane, 0, "failed"))
                        .expect("JSON");
                    value["alert"] =
                        serde_json::json!({ "consecutive_failures": 1, "firing": true });
                    serde_json::from_value(value).expect("a result")
                })
                .collect();
            metered.meter().add(0, &window);
        }

        let text = metrics.render(0);
        let series = samples(&text).len() as u64;
        // With the version, and without the three states, which nothing reports in this test.
        assert_eq!(series, 6210 + 1 - 3);
        let numbers = metrics.held() as u64;
        let counted = shape.bytes(LANES as usize);
        let (written, held, estimated) = (
            text.len() as u64 / series,
            numbers / series,
            counted / series,
        );
        println!("bytes for each series: {written} of text, {held} held, {estimated} estimated");
        // A line of the text is about 110 bytes, and the numbers behind it a few.
        assert!((90..130).contains(&written), "{written}");
        assert!(held < 32, "{held}");
        // What `docs/running.md` says: about 1.4 KiB.
        assert!((1200..1536).contains(&estimated), "{estimated}");
    }

    #[tokio::test(start_paused = true)]
    async fn writes_the_text_again_only_after_a_while() {
        let metrics = Metrics::default();
        let metered = metrics.meter(shape());
        let first = metrics.body().await;
        metered
            .meter()
            .add(0, &[result("amount", "null_ratio", 0, 0, "passed")]);
        assert!(Arc::ptr_eq(&first, &metrics.body().await));
        tokio::time::advance(super::REFRESH).await;
        let second = metrics.body().await;
        assert!(second.contains(r#"dqstream_windows_total{pipeline="orders"} 1"#));
    }
}
