// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! One measured run: topics, engine, generator and observer.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use rdkafka::{Message, consumer::BaseConsumer};
use serde::Serialize;

use crate::{
    checks::{Checks, DRIFT, RECORD},
    engine::{Engine, Metrics, Usage},
    expect::{Expectation, Seen, Window},
    kafka::{self, Broker, Feed},
    records::{Records, field_name},
    schedule::{Phase, Schedule},
    stats::{Latency, float, slope},
    tool::{self, Limits, Tool},
};

/// GiB of input topics the broker keeps in a paced run unless the command line says otherwise.
pub(crate) const KEPT_GIB: u64 = 12;
/// How long the last results may take after the last record.
const PATIENCE: Duration = Duration::from_secs(600);
/// Lines of the engine's log that go with the error of a failed run; they often say why.
const LOG_LINES: usize = 20;
/// Unfinished lanes named in the error of a failed run.
const LANES_NAMED: usize = 8;

/// The load of one run.
#[derive(Debug, Clone)]
pub(crate) struct Load {
    /// Pipelines, each with its own topic.
    pub pipelines: u64,
    /// Partitions of each topic.
    pub partitions: u64,
    /// Checked fields of each record.
    pub fields: usize,
    /// How windows close.
    pub window: Window,
    /// Write every record to one partition.
    pub skew: bool,
    /// Rates and how long each lasts.
    pub phases: Vec<Phase>,
    /// Cores the engine is held to; all of them if `None`.
    pub cores: Option<usize>,
    /// Give up once this many seconds of records are waiting.
    pub give_up_after: Option<u64>,
}

impl Default for Load {
    /// The reference load of the project plan, without a rate.
    fn default() -> Self {
        Self {
            pipelines: 1,
            partitions: 3,
            fields: 5,
            window: Window::Count(1000),
            skew: false,
            phases: Vec::new(),
            cores: None,
            give_up_after: None,
        }
    }
}

impl Load {
    /// This load at one rate for a while.
    ///
    /// # Arguments
    ///
    /// * `rate` - records per second.
    /// * `seconds` - how long.
    pub(crate) fn at(&self, rate: u64, seconds: u32) -> Self {
        Self {
            phases: vec![Phase { seconds, rate }],
            ..self.clone()
        }
    }

    /// The schedule of this load.
    fn schedule(&self) -> Schedule {
        Schedule::new(
            self.phases.clone(),
            self.pipelines * self.partitions,
            self.skew,
        )
    }
}

/// The state of a run during one of its seconds.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Second {
    /// Seconds since the first record was due.
    pub at: u64,
    /// Mean latency of the windows that ended in this second, in milliseconds.
    pub latency_ms: f64,
    /// Records covered by the results that arrived in this second.
    pub taken_in: u64,
    /// Records due and not yet covered by a result.
    pub waiting: u64,
}

/// What a paced run measured.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Measured {
    /// Records per second of the last phase.
    pub rate: u64,
    /// Event-time latency after warm-up.
    pub latency: Latency,
    /// Growth of the latency after warm-up, in milliseconds per second.
    pub latency_slope: f64,
    /// Seconds of records still waiting when the last one was due.
    pub waiting_seconds: f64,
    /// Peak resident memory of the engine.
    pub peak_mib: f64,
    /// Most memory charged to the control group of a limited engine, cached files included.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub charged_mib: Option<f64>,
    /// Processor seconds per million records, after warm-up.
    pub cpu_seconds_per_million: f64,
    /// Cores in use on average, after warm-up.
    pub cores_busy: f64,
    /// Furthest the generator fell behind its schedule, in milliseconds.
    pub generator_late_ms: u64,
    /// The run was given up because too much was waiting.
    pub gave_up: bool,
    /// Second by second.
    pub series: Vec<Second>,
}

/// What a run on a backlog measured.
#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct CaughtUp {
    /// Records per second, from the start of the engine to the last result.
    pub rate: f64,
    /// Records per second between the first and the last result, which leaves out what the engine
    /// needs to start; 0 if all results came at once.
    pub rate_once_started: f64,
    /// Seconds from the start of the engine to its first result.
    pub first_result_seconds: f64,
    /// Peak resident memory of the engine.
    pub peak_mib: f64,
}

/// What every run needs.
#[derive(Debug)]
pub(crate) struct Setup {
    /// The Kafka to measure against.
    pub broker: Broker,
    /// The `dqstream` binary.
    pub engine: PathBuf,
    /// Where the engine is run, with its configuration and log.
    pub directory: PathBuf,
    /// Prefix of this process's topics and groups.
    pub name: String,
    /// Runs made so far, to name the next one.
    pub runs: std::cell::Cell<u32>,
    /// The checks of every field.
    pub checks: Checks,
    /// Most peak memory of the engine that a run may reach, in MiB; no limit if `None`.
    pub max_rss_mib: Option<u64>,
    /// GiB of input topics the broker keeps in a paced run, over all partitions written.
    pub kept_gib: u64,
    /// What is measured.
    pub tool: Tool,
    /// What it may use; anything if `None`.
    pub limits: Option<Limits>,
    /// Processes of `dqstream` that share the work.
    pub processes: usize,
    /// Whether `dqstream` serves metrics, and whether they are scraped.
    pub metrics: Metrics,
}

/// The topics of one run.
#[derive(Debug)]
struct Topics {
    /// Prefix of the run.
    run: String,
    /// One input per pipeline.
    inputs: Vec<String>,
    /// Where all pipelines publish.
    results: String,
}

/// The reader of results with what it expects, and what it has seen.
struct Observer {
    /// Reads the result topic.
    consumer: BaseConsumer,
    /// What the results have to say.
    expectation: Expectation,
    /// Partitions of each input topic.
    partitions: u64,
    /// Every check, as the name of its field and its kind, in the order of the expectation.
    checks: Vec<(String, &'static str)>,
    /// When the first result was read, and the records covered at that time.
    first: Option<(Instant, u64)>,
    /// Records covered so far.
    covered: u64,
    /// When the schedule starts, by the monotonic clock that paces the generator.
    start: Instant,
    /// The same moment as the records' timestamps have it.
    epoch_ms: i64,
    /// Per window: seconds from the start to its event time, and its latency in milliseconds.
    samples: Vec<(f64, f64)>,
}

impl Observer {
    /// Takes in the results that have arrived, waiting at most `wait` for the first.
    ///
    /// # Arguments
    ///
    /// * `wait` - how long to wait for the first result.
    fn poll(&mut self, wait: Duration) -> Result<()> {
        let mut wait = wait;
        let mut taken = 0;
        // Bounded, so that the engine is still watched while results pour in.
        while taken < 20_000
            && let Some(message) = self.consumer.poll(wait)
        {
            wait = Duration::ZERO;
            taken += 1;
            let Ok(message) = message else { continue };
            // Not the wall clock: it may drift from the clock the schedule runs on, and the
            // difference would be counted as latency.
            let since = Instant::now().saturating_duration_since(self.start);
            let now = self.epoch_ms + i64::try_from(since.as_millis())?;
            let result: serde_json::Value =
                serde_json::from_slice(message.payload().unwrap_or_default())?;
            self.take(&result, now)?;
        }
        Ok(())
    }

    /// Checks one result and, for the first check, notes its latency.
    ///
    /// # Arguments
    ///
    /// * `result` - as published.
    /// * `now` - when it was read.
    fn take(&mut self, result: &serde_json::Value, now: i64) -> Result<()> {
        let window = &result["window"];
        let number = |value: &serde_json::Value| -> Result<u64> {
            value
                .as_u64()
                .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
                .with_context(|| format!("not a number in {result}"))
        };
        let pipeline: u64 = result["pipeline"]
            .as_str()
            .and_then(|name| name.strip_prefix('p'))
            .and_then(|name| name.parse().ok())
            .context("a result of an unknown pipeline")?;
        // The generated records pass every check. A window that a check could not judge would say
        // little about its cost.
        ensure!(
            result["status"] == "passed",
            "the run is void: a check did not pass on generated records: {result}"
        );
        let check = self
            .checks
            .iter()
            .position(|(field, kind)| {
                result["target"] == field.as_str() && result["check"]["kind"] == *kind
            })
            .context("a result of an unknown check")?;
        let seen = Seen {
            lane: pipeline * self.partitions + number(&window["lane"])?,
            check,
            first: number(&window["first_position"])?,
            last: number(&window["last_position"])?,
            record_count: number(&window["record_count"])?,
            malformed: number(&result["records"]["malformed"])?,
            observed: result["observed"].as_f64(),
        };
        let new = self
            .expectation
            .take(seen)
            .map_err(|wrong| anyhow!("the run is void: {wrong}"))?;
        if new && check == 0 {
            self.covered += seen.record_count;
            self.first.get_or_insert((Instant::now(), self.covered));
            let end: jiff::Timestamp = window["end_time"]
                .as_str()
                .context("a result without an end time")?
                .parse()?;
            let end = end.as_millisecond();
            let since = float(u64::try_from(end - self.epoch_ms).unwrap_or(0)) / 1000.0;
            let latency = float(u64::try_from(now - end).unwrap_or(0));
            self.samples.push((since, latency));
        }
        Ok(())
    }
}

/// The wall clock in milliseconds since the Unix epoch.
fn now_ms() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

/// The latest time not after `at` at which a window of a duration starts, if windows are counted
/// from the epoch, as other tools do. `dqstream` starts a window with its first record; with a
/// record every millisecond in each lane, both mean the same windows.
///
/// # Arguments
///
/// * `at` - milliseconds since the Unix epoch.
/// * `window` - how windows close; a number of records needs no alignment.
fn aligned(at: i64, window: Window) -> Result<i64> {
    Ok(match window {
        Window::Count(_) => at,
        Window::Duration(millis) => at - at.rem_euclid(i64::try_from(millis)?),
    })
}

/// Kibibytes as mebibytes.
///
/// # Arguments
///
/// * `kib` - an amount of memory in kibibytes.
fn mib(kib: u64) -> f64 {
    float(kib) / 1024.0
}

/// Fails if the engine reached more memory in a run than the limit allows.
///
/// # Arguments
///
/// * `limit` - most peak memory a run may reach, in MiB; anything goes if `None`.
/// * `peak_mib` - what the engine reached.
///
/// # Errors
///
/// Returns both figures if `peak_mib` is above `limit`.
fn within_limit(limit: Option<u64>, peak_mib: f64) -> Result<()> {
    if let Some(limit) = limit {
        ensure!(
            peak_mib <= float(limit),
            "the engine reached a peak of {peak_mib:.1} MiB, above the limit of {limit} MiB \
             (--max-rss-mib)"
        );
    }
    Ok(())
}

impl Setup {
    /// Creates the topics of a new run.
    ///
    /// # Arguments
    ///
    /// * `load` - says how many topics and partitions.
    /// * `keep` - bytes kept per input partition; everything if `None`.
    fn topics(&self, load: &Load, keep: Option<u64>) -> Result<Topics> {
        self.runs.set(self.runs.get() + 1);
        let run = format!("{}-{}", self.name, self.runs.get());
        let topics = Topics {
            inputs: (0..load.pipelines)
                .map(|pipeline| format!("{run}-in{pipeline}"))
                .collect(),
            results: format!("{run}-results"),
            run,
        };
        for input in &topics.inputs {
            self.broker.create(input, load.partitions, keep)?;
        }
        self.broker.create(&topics.results, 1, None)?;
        Ok(topics)
    }

    /// Deletes the topics of a run.
    ///
    /// # Arguments
    ///
    /// * `topics` - of that run.
    fn remove(&self, topics: Topics) -> Result<()> {
        let mut all = topics.inputs;
        all.push(topics.results);
        self.broker.delete(&all)
    }

    /// Starts the engine with the pipelines of a load.
    ///
    /// # Arguments
    ///
    /// * `load` - pipelines, fields, window and cores.
    /// * `topics` - what it reads and writes.
    fn start(&self, load: &Load, topics: &Topics) -> Result<Engine> {
        let Broker { address } = &self.broker;
        if let Some(adapter) = self.tool.adapter() {
            let limits = self
                .limits
                .context("another tool is measured with limits: give --cores and --memory-mib")?;
            let work = tool::work(
                address,
                &topics.inputs,
                &topics.results,
                load,
                self.checks,
                limits,
            )?;
            return Engine::adapter(&adapter, &self.directory, &work, limits);
        }
        let processing = match load.window {
            Window::Count(records) => format!("window_size: {records}"),
            // A duration needs a size as well; this one is never reached.
            Window::Duration(millis) => format!(
                "window_duration: {}s, window_size: {}",
                millis / 1000,
                u64::MAX
            ),
        };
        let mut yaml = "version: 1\npipelines:\n".to_string();
        for (pipeline, input) in topics.inputs.iter().enumerate() {
            write!(
                yaml,
                "- name: p{pipeline}\n  \
                   source: {{ kind: kafka, connection: '{address}', topic: '{input}', group_id: '{input}' }}\n  \
                   sinks: [{{ kind: kafka, connection: '{address}', topic: '{}' }}]\n  \
                   processing: {{ {processing} }}\n  \
                   targets:\n",
                topics.results
            )?;
            for (number, field) in (0..load.fields).map(|number| (number, field_name(number))) {
                writeln!(
                    yaml,
                    "  - {{ field: {field}, extract: {{ mode: json_root, rule: $.payload.{field} }}, \
                     checks: {} }}",
                    self.checks.yaml(number)
                )?;
            }
            if let Some(config) = self.checks.drift(load.fields) {
                writeln!(
                    yaml,
                    "  - {{ record: {RECORD}, fields: {{}}, checks: [{{ kind: {DRIFT}, config: {config} }}] }}"
                )?;
            }
        }
        Engine::start(
            &self.engine,
            &self.directory,
            &yaml,
            load.cores,
            self.limits,
            self.processes,
            self.metrics,
        )
    }

    /// The observer of a run.
    ///
    /// # Arguments
    ///
    /// * `load` - what is sent.
    /// * `topics` - of the run.
    /// * `start` - when the schedule starts.
    /// * `epoch_ms` - the same moment as written into the records' timestamps.
    fn observer(
        &self,
        load: &Load,
        topics: &Topics,
        start: Instant,
        epoch_ms: i64,
    ) -> Result<Observer> {
        let checks: Vec<(usize, &'static str)> = (0..load.fields)
            .flat_map(|field| {
                let kinds = self.checks.of(field).into_iter();
                kinds.map(move |(kind, _)| (field, kind))
            })
            // The check of the record comes after those of the fields.
            .chain(self.checks.drift(load.fields).map(|_| (load.fields, DRIFT)))
            .collect();
        Ok(Observer {
            consumer: self.broker.reader(
                std::slice::from_ref(&topics.results),
                &format!("{}-watch", topics.run),
            )?,
            partitions: load.partitions,
            checks: checks
                .iter()
                .map(|(field, kind)| {
                    let of_record = *field == load.fields;
                    let target = if of_record {
                        RECORD.into()
                    } else {
                        field_name(*field)
                    };
                    (target, *kind)
                })
                .collect(),
            expectation: Expectation::new(load.schedule(), load.window, checks),
            first: None,
            covered: 0,
            start,
            epoch_ms,
            samples: Vec::new(),
        })
    }

    /// How fast generator and broker are alone, for the partitions of a load.
    ///
    /// # Arguments
    ///
    /// * `load` - says how many pipelines, partitions and fields.
    pub(crate) fn ceiling(&self, load: &Load) -> Result<f64> {
        let load = load.at(1_000_000, 3);
        let topics = self.topics(&load, None)?;
        let records = Records::new(load.fields);
        let rate = kafka::ceiling(&Feed {
            broker: &self.broker,
            topics: &topics.inputs,
            partitions: load.partitions,
            schedule: &load.schedule(),
            records: &records,
            epoch_ms: now_ms()?,
        })?;
        self.remove(topics)?;
        Ok(rate)
    }

    /// Adds the end of the engine's log to the error of a run.
    ///
    /// # Arguments
    ///
    /// * `error` - why the run failed.
    pub(crate) fn with_log(&self, error: &anyhow::Error) -> anyhow::Error {
        let read = |file| fs::read_to_string(self.directory.join(file)).unwrap_or_default();
        let log = read("engine.log") + &read("adapter.err");
        let lines: Vec<&str> = log.lines().collect();
        let last = lines[lines.len().saturating_sub(LOG_LINES)..].join("\n");
        anyhow!("{error:#}\nlast lines of the engine's log:\n{last}")
    }

    /// The engine works through records that are already there, as fast as it can.
    ///
    /// # Arguments
    ///
    /// * `load` - its records are all written first; the rate only spaces their timestamps.
    pub(crate) fn catch_up(&self, load: &Load) -> Result<CaughtUp> {
        let topics = self.topics(load, None)?;
        let records = Records::new(load.fields);
        let schedule = load.schedule();
        let epoch_ms = aligned(now_ms()? - i64::try_from(schedule.millis())?, load.window)?;
        Feed {
            broker: &self.broker,
            topics: &topics.inputs,
            partitions: load.partitions,
            schedule: &schedule,
            records: &records,
            epoch_ms,
        }
        .run(None, &AtomicBool::new(false))?;
        let mut observer = self.observer(load, &topics, Instant::now(), epoch_ms)?;
        let start = Instant::now();
        let mut engine = self.start(load, &topics)?;
        let peak =
            drain(&mut observer, &mut engine, start).map_err(|error| self.with_log(&error))?;
        let rate = float(observer.covered) / start.elapsed().as_secs_f64();
        let (first, covered) = observer.first.context("no result")?;
        let rest = float(observer.covered - covered);
        let rate_once_started = if rest > 0.0 {
            rest / first.elapsed().as_secs_f64()
        } else {
            0.0
        };
        drop(engine);
        self.remove(topics)?;
        let peak_mib = mib(peak);
        within_limit(self.max_rss_mib, peak_mib)?;
        Ok(CaughtUp {
            rate,
            rate_once_started,
            first_result_seconds: first.duration_since(start).as_secs_f64(),
            peak_mib,
        })
    }

    /// What is sent before a run when tools are compared: some seconds at a low rate, the same for
    /// every tool. Spark compiles its queries when the first records arrive, for longer than a
    /// tool may be behind. It counts for nothing but the peak of the memory.
    fn lead_in(&self) -> Option<Phase> {
        self.limits.map(|_| Phase {
            seconds: 45,
            rate: 5000,
        })
    }

    /// Sends the load on its schedule and measures the engine while it takes it.
    ///
    /// # Arguments
    ///
    /// * `load` - what to send.
    /// * `warm_up` - share of the run, in percent, that is left out of the figures.
    pub(crate) fn paced(&self, load: &Load, warm_up: u64) -> Result<Measured> {
        let lead_ms = u64::from(self.lead_in().map_or(0, |lead| lead.seconds)) * 1000;
        let load = &Load {
            phases: self
                .lead_in()
                .into_iter()
                .chain(load.phases.clone())
                .collect(),
            ..load.clone()
        };
        let schedule = load.schedule();
        let rate = load.phases.last().context("a load without a rate")?.rate;
        let busy = if load.skew {
            1
        } else {
            load.pipelines * load.partitions
        };
        let topics = self.topics(load, Some((self.kept_gib << 30) / busy))?;
        let records = Records::new(load.fields);
        let mut engine = self.start(load, &topics)?;
        let (now, now_ms) = (Instant::now(), now_ms()?);
        let joined = now_ms + i64::try_from(self.tool.join().as_millis())?;
        // The start of the next window, so that no time is due before the tool has joined.
        let epoch_ms = match load.window {
            Window::Count(_) => joined,
            Window::Duration(millis) => aligned(joined + i64::try_from(millis)? - 1, load.window)?,
        };
        let start = now + Duration::from_millis(u64::try_from(epoch_ms - now_ms)?);
        let mut observer = self.observer(load, &topics, start, epoch_ms)?;
        let feed = Feed {
            broker: &self.broker,
            topics: &topics.inputs,
            partitions: load.partitions,
            schedule: &schedule,
            records: &records,
            epoch_ms,
        };
        // Records that may be in windows that are still open.
        let open = match load.window {
            Window::Count(size) => size * busy,
            Window::Duration(millis) => rate * millis / 1000,
        };
        let stop = AtomicBool::new(false);
        let warm_up_ms = lead_ms + (schedule.millis() - lead_ms) * warm_up / 100;
        let watched = thread::scope(|scope| {
            let writer = scope.spawn(|| feed.run(Some(start), &stop));
            let watched = watch(
                &mut observer,
                &mut engine,
                &schedule,
                load.give_up_after.map(|seconds| seconds * rate + open),
                (start, lead_ms, warm_up_ms),
            );
            stop.store(true, Ordering::Relaxed);
            let late = writer
                .join()
                .map_err(|_| anyhow!("the generator panicked"))??;
            watched.map(|watched| (watched, late))
        });
        drop(engine);
        self.remove(topics)?;
        let (watched, generator_late_ms) = watched.map_err(|error| self.with_log(&error))?;

        let warm_seconds = float(warm_up_ms) / 1000.0;
        let after: Vec<(f64, f64)> = observer
            .samples
            .iter()
            .copied()
            .filter(|sample| sample.0 >= warm_seconds)
            .collect();
        let waiting = observer
            .expectation
            .covered()
            .saturating_sub(watched.covered_at_end);
        let taken = watched
            .covered_at_end
            .saturating_sub(watched.covered_at_warm_up);
        let cpu = watched.used_at_end.cpu_seconds - watched.used_at_warm_up.cpu_seconds;
        let seconds = float(schedule.millis() - warm_up_ms) / 1000.0;
        let peak_mib = mib(watched.peak_kib);
        within_limit(self.max_rss_mib, peak_mib)?;
        Ok(Measured {
            rate,
            latency: Latency::of(after.iter().map(|sample| sample.1).collect()),
            latency_slope: slope(&after),
            waiting_seconds: float(waiting) / float(rate),
            peak_mib,
            charged_mib: watched.used_at_end.charged_kib.map(mib),
            cpu_seconds_per_million: cpu * 1e6 / float(taken.max(1)),
            cores_busy: cpu / seconds,
            generator_late_ms,
            gave_up: watched.gave_up,
            series: series(&observer.samples, watched.seconds, lead_ms / 1000),
        })
    }
}

/// Reads results until every expected one has arrived, and returns the peak memory in kibibytes.
///
/// # Arguments
///
/// * `observer` - reads the results.
/// * `engine` - the system under test.
/// * `start` - when the engine was started.
fn drain(observer: &mut Observer, engine: &mut Engine, start: Instant) -> Result<u64> {
    let mut peak = 0;
    while !observer.expectation.complete() {
        ensure!(start.elapsed() < PATIENCE, "{}", unfinished(observer));
        observer.poll(Duration::from_millis(100))?;
        engine.running()?;
        peak = peak.max(engine.usage()?.memory_kib);
    }
    Ok(peak)
}

/// What is still missing from a run that took too long.
///
/// # Arguments
///
/// * `observer` - with what has arrived.
fn unfinished(observer: &Observer) -> String {
    let behind = observer.expectation.behind();
    let mut text = format!(
        "only {} of {} records were checked; {} lanes are unfinished:",
        observer.covered,
        observer.expectation.covered(),
        behind.len()
    );
    for (lane, reached, expected) in behind.into_iter().take(LANES_NAMED) {
        let (pipeline, partition) = (lane / observer.partitions, lane % observer.partitions);
        // Writing to a `String` cannot fail.
        let _ = write!(text, " p{pipeline}/{partition} at {reached} of {expected},");
    }
    text
}

/// What watching a paced run found.
struct Watched {
    /// Records covered at the end of the warm-up.
    covered_at_warm_up: u64,
    /// Records covered when the last record was due.
    covered_at_end: u64,
    /// Usage at the end of the warm-up.
    used_at_warm_up: Usage,
    /// Usage when the last record was due.
    used_at_end: Usage,
    /// Largest memory use seen.
    peak_kib: u64,
    /// Too much was waiting.
    gave_up: bool,
    /// Per second of the run: records taken in and records waiting.
    seconds: BTreeMap<u64, (u64, u64)>,
}

/// Follows a run until every expected result has arrived.
///
/// # Arguments
///
/// * `observer` - reads the results.
/// * `engine` - the system under test.
/// * `schedule` - what is being sent.
/// * `most_waiting` - give up when more records than this wait.
/// * `timing` - when the schedule starts, and by which of its milliseconds the lead-in and the
///   warm-up are over.
fn watch(
    observer: &mut Observer,
    engine: &mut Engine,
    schedule: &Schedule,
    most_waiting: Option<u64>,
    timing: (Instant, u64, u64),
) -> Result<Watched> {
    let (start, lead_ms, warm_up_ms) = timing;
    let mut warm = None;
    let mut end = None;
    let mut peak_kib = 0;
    let mut seconds: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut before = 0;
    let mut sampled = Instant::now();
    loop {
        observer.poll(Duration::from_millis(20))?;
        let now = u64::try_from(start.elapsed().as_millis())?;
        if sampled.elapsed() < Duration::from_millis(100) && end.is_none() {
            continue;
        }
        sampled = Instant::now();
        engine.running()?;
        let used = engine.usage()?;
        peak_kib = peak_kib.max(used.memory_kib);
        let waiting = schedule.due_by(now).saturating_sub(observer.covered);
        if now < schedule.millis() {
            let second = seconds.entry(now / 1000).or_default();
            second.0 += observer.covered - before;
            second.1 = waiting;
        }
        before = observer.covered;
        if warm.is_none() && now >= warm_up_ms {
            warm = Some((observer.covered, used));
        }
        if end.is_none() && now >= schedule.millis() {
            end = Some((observer.covered, used));
        }
        let gave_up =
            end.is_none() && now >= lead_ms && most_waiting.is_some_and(|most| waiting > most);
        let complete = end.is_some() && observer.expectation.complete();
        if gave_up || complete {
            let end = end.unwrap_or((observer.covered, used));
            let warm = warm.unwrap_or((0, Usage::default()));
            return Ok(Watched {
                covered_at_warm_up: warm.0,
                covered_at_end: end.0,
                used_at_warm_up: warm.1,
                used_at_end: end.1,
                peak_kib,
                gave_up,
                seconds,
            });
        }
        if start.elapsed() > Duration::from_millis(schedule.millis()) + PATIENCE {
            bail!("{}", unfinished(observer));
        }
    }
}

/// Puts the latencies and the counts of a run side by side, second by second.
///
/// # Arguments
///
/// * `samples` - event time in seconds and latency of every window.
/// * `seconds` - records taken in and waiting, per second.
/// * `lead` - seconds of the lead-in, which is left out.
fn series(samples: &[(f64, f64)], seconds: BTreeMap<u64, (u64, u64)>, lead: u64) -> Vec<Second> {
    let mut latencies: BTreeMap<u64, (f64, u64)> = BTreeMap::new();
    for &(since, latency) in samples {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "seconds of a run, not negative"
        )]
        let second = latencies.entry(since as u64).or_default();
        second.0 += latency;
        second.1 += 1;
    }
    seconds
        .into_iter()
        .filter(|(second, _)| *second >= lead)
        .map(|(second, (taken_in, waiting))| Second {
            at: second - lead,
            latency_ms: latencies
                .get(&second)
                .map_or(0.0, |(sum, count)| sum / float(*count)),
            taken_in,
            waiting,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{Window, aligned, within_limit};

    #[test]
    fn starts_windows_of_a_duration_on_their_multiples() {
        let at = |window| aligned(12_345, window).expect("in range");
        assert_eq!(at(Window::Duration(1000)), 12_000);
        assert_eq!(at(Window::Count(1000)), 12_345);
    }

    #[test]
    fn fails_only_above_the_memory_limit() {
        assert!(within_limit(None, 4096.0).is_ok());
        assert!(within_limit(Some(40), 16.5).is_ok());
        assert!(within_limit(Some(40), 40.0).is_ok());
        let error = within_limit(Some(40), 40.1).expect_err("above the limit");
        assert_eq!(
            error.to_string(),
            "the engine reached a peak of 40.1 MiB, above the limit of 40 MiB (--max-rss-mib)"
        );
    }
}
