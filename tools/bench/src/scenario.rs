// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The scenarios of `docs/design/benchmarking.md`.

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    expect::Window,
    run::{CaughtUp, Load, Measured, Setup},
    schedule::Phase,
    stats::{Spread, float},
};

/// The scenarios, in the order `all` runs them: the search comes before those that use its rate.
pub(crate) const NAMES: [&str; 12] = [
    "smoke",
    "load",
    "reference",
    "soak",
    "catch-up",
    "sustainable",
    "windows",
    "skew",
    "fluctuating",
    "overload",
    "dense",
    "scaling",
];

/// Records per second of the reference load.
const REFERENCE: u64 = 100_000;
/// Records per second of the steps of the load test.
const STEPS: [u64; 13] = [
    10_000, 25_000, 50_000, 100_000, 200_000, 300_000, 400_000, 500_000, 600_000, 700_000, 800_000,
    900_000, 1_000_000,
];
/// Length of a measured run in seconds; a quarter of it is warm-up.
const SECONDS: u32 = 160;
/// Share of a run that is warm-up, in percent (Karimov et al.).
const WARM_UP: u64 = 25;
/// A backlog of windows of a duration: records per second of their timestamps.
const BACKLOG_RATE: u64 = 100_000;
/// Seconds that such a backlog covers.
const BACKLOG_SECONDS: u32 = 30;
/// Length of one step of the search for the sustainable rate.
const PROBE_SECONDS: u32 = 60;
/// Most the latency of a sustained rate grows, in milliseconds per second.
const MOST_SLOPE: f64 = 10.0;
/// Most seconds of records that wait at the end of a sustained run.
const MOST_WAITING: f64 = 2.0;
/// Furthest the generator may fall behind its schedule, in milliseconds.
const MOST_LATE_MS: u64 = 1000;
/// A run is given up once this many seconds of records are waiting; more would outlast what the
/// broker keeps of a partition.
const GIVE_UP_SECONDS: u64 = 10;
/// Void runs after which a load is given up.
const MOST_VOID: u32 = 3;
/// Above this share of what generator and broker carry, a rate says nothing about the engine.
const BROKER_BOUND: f64 = 0.8;

/// What the scenarios are run with.
#[derive(Debug, Clone, Default)]
pub(crate) struct Options {
    /// Runs of each headline figure, of which the median is reported.
    pub runs: u32,
    /// Sustainable rate to use; found by `sustainable` if not given.
    pub rate: Option<u64>,
    /// Records per second of `reference` and `windows`, those of the reference load if not given;
    /// or the one step of `load` to measure.
    pub load: Option<u64>,
    /// Where the search for the sustainable rate starts from, instead of what the engine reaches
    /// on a backlog. A tool may sustain more on live records than on a backlog.
    pub most: Option<u64>,
    /// How windows close; 1,000 records if not given. With a duration, `windows` and `catch-up`
    /// try other durations instead of other sizes.
    pub window: Option<Window>,
}

impl Options {
    /// The reference load with the window that was asked for, without a rate.
    fn base(&self) -> Load {
        Load {
            window: self.window.unwrap_or(Load::default().window),
            ..Load::default()
        }
    }
}

/// The figures of several runs of one load.
#[derive(Debug, Serialize)]
struct Repeated {
    /// Records per second.
    rate: u64,
    /// Runs that were thrown away because the generator fell behind.
    void_runs: u32,
    /// The engine kept up in every run. If not, the last run was given up and the figures are
    /// those of the runs before it.
    kept_up: bool,
    /// Median latency of each run, in milliseconds.
    latency_p50_ms: Spread,
    /// 99th percentile of each run; absent if no run had enough windows for one.
    latency_p99_ms: Option<Spread>,
    /// Largest latency of each run.
    latency_max_ms: Spread,
    /// Peak resident memory.
    peak_mib: Spread,
    /// Processor seconds per million records.
    cpu_seconds_per_million: Spread,
    /// Cores in use on average.
    cores_busy: Spread,
    /// Every run, without its time series.
    runs: Vec<Measured>,
}

/// One step of the search.
#[derive(Debug, Serialize)]
struct Probe {
    /// Records per second that were tried.
    rate: u64,
    /// The engine kept up.
    sustained: bool,
    /// Growth of the latency, in milliseconds per second.
    latency_slope: f64,
    /// Seconds of records waiting at the end.
    waiting_seconds: f64,
    /// Furthest the generator fell behind.
    generator_late_ms: u64,
    /// The run was stopped early.
    gave_up: bool,
    /// Why the rate could not be measured, which counts as not sustained.
    error: Option<String>,
}

/// The search for the sustainable rate.
#[derive(Debug, Serialize)]
struct Search {
    /// What generator and broker carry alone, in records per second.
    ceiling: f64,
    /// What the engine reaches on a backlog; with windows of a duration, half as much again.
    /// Absent if the search was told where to start.
    catch_up: Option<f64>,
    /// The search was between 0 and this rate, which was not tried itself.
    below: u64,
    /// The steps taken.
    probes: Vec<Probe>,
    /// The highest rate found that was sustained.
    rate: u64,
    /// The rate is too close to the ceiling to say much about the engine.
    bounded_by_broker: bool,
    /// The next higher rate could not be tried because the generator fell behind, so the
    /// engine may sustain more.
    bounded_by_driver: bool,
}

/// Runs one scenario and returns what it measured.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `name` - one of [`NAMES`].
/// * `options` - runs and the sustainable rate; `sustainable` sets the latter.
pub(crate) fn run(setup: &Setup, name: &str, options: &mut Options) -> Result<Value> {
    let reference = options.base();
    let steady = options.load.unwrap_or(REFERENCE);
    let value = match name {
        "smoke" => {
            let smoke = repeat(setup, &reference.at(10_000, 60), 1)?;
            // A run that was given up did not wait for every window, and has no figures. The
            // engine's log often says why it stopped producing results.
            if !smoke.kept_up {
                return Err(setup.with_log(&anyhow!(
                    "the engine fell more than {GIVE_UP_SECONDS} s behind at {} records/s, so \
                     its windows were not all checked",
                    smoke.rate
                )));
            }
            json!(smoke)
        }
        "load" => load_test(setup, &reference, options.load)?,
        "reference" => json!(repeat(setup, &reference.at(steady, SECONDS), options.runs)?),
        "soak" => json!(repeat(setup, &reference.at(REFERENCE, 600), 1)?),
        "catch-up" => catch_up(setup, options)?,
        "sustainable" => {
            let found = search(setup, &reference, options.most)?;
            options.rate = Some(found.rate);
            let full = reference.at(found.rate, SECONDS);
            let most = reference.at(found.rate * 9 / 10, SECONDS);
            json!({
                "search": found,
                "at_100_percent": repeat(setup, &full, options.runs)?,
                "at_90_percent": repeat(setup, &most, options.runs)?,
            })
        }
        "windows" => windows(setup, options, steady)?,
        "skew" => {
            let twelve = Load {
                partitions: 12,
                ..reference
            };
            let skewed = Load {
                skew: true,
                ..twelve.clone()
            };
            json!({
                "balanced": repeat(setup, &twelve.at(REFERENCE, SECONDS), 1)?,
                "one_partition": repeat(setup, &skewed.at(REFERENCE, SECONDS), 1)?,
            })
        }
        "fluctuating" => fluctuating(setup, &reference, rate(options)?)?,
        "overload" => overload(setup, &reference, rate(options)?)?,
        "dense" => {
            let dense = Load {
                pipelines: 8,
                partitions: 12,
                fields: 20,
                ..reference
            };
            let found = search(setup, &dense, None)?;
            let full = dense.at(found.rate, SECONDS);
            json!({ "search": found, "at_100_percent": repeat(setup, &full, 1)? })
        }
        "scaling" => scaling(setup)?,
        unknown => bail!("unknown scenario '{unknown}'"),
    };
    Ok(value)
}

/// The sustainable rate, which some scenarios are relative to.
///
/// # Arguments
///
/// * `options` - where it is kept.
fn rate(options: &Options) -> Result<u64> {
    options
        .rate
        .context("run `sustainable` first, or give --rate")
}

/// Runs a load several times and summarizes the runs.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `load` - with its rates.
/// * `runs` - how often.
fn repeat(setup: &Setup, load: &Load, runs: u32) -> Result<Repeated> {
    let load = Load {
        give_up_after: Some(GIVE_UP_SECONDS),
        ..load.clone()
    };
    let mut measured: Vec<Measured> = Vec::new();
    let mut void = 0;
    let mut kept_up = true;
    while kept_up && measured.len() < usize::try_from(runs.max(1))? {
        let mut run = setup.paced(&load, WARM_UP)?;
        if run.generator_late_ms > MOST_LATE_MS {
            void += 1;
            println!(
                "  void run: the generator fell {} ms behind",
                run.generator_late_ms
            );
            ensure!(void <= MOST_VOID, "the generator cannot keep its schedule");
            continue;
        }
        kept_up = !run.gave_up;
        if !kept_up {
            println!("  did not keep up at {} records/s", run.rate);
        }
        println!(
            "  {} records/s: latency p50 {:.0} ms, p99 {}, max {:.0} ms ({} windows), peak \
             {:.0} MiB, {:.2} cores, {:.2} s behind",
            run.rate,
            run.latency.p50,
            run.latency
                .p99
                .map_or_else(|| "-".to_string(), |p99| format!("{p99:.0} ms")),
            run.latency.max,
            run.latency.samples,
            run.peak_mib,
            run.cores_busy,
            run.waiting_seconds,
        );
        run.series.clear();
        measured.push(run);
    }
    let sustained = || measured.iter().filter(|run| !run.gave_up);
    let spread = |figure: fn(&Measured) -> f64| Spread::of(sustained().map(figure));
    Ok(Repeated {
        rate: measured[0].rate,
        void_runs: void,
        kept_up,
        latency_p50_ms: spread(|run| run.latency.p50),
        latency_p99_ms: sustained()
            .any(|run| run.latency.p99.is_some())
            .then(|| Spread::of(sustained().filter_map(|run| run.latency.p99))),
        latency_max_ms: spread(|run| run.latency.max),
        peak_mib: spread(|run| run.peak_mib),
        cpu_seconds_per_million: spread(|run| run.cpu_seconds_per_million),
        cores_busy: spread(|run| run.cores_busy),
        runs: measured,
    })
}

/// Raises the load step by step until the engine does not keep up: latency, memory and processor
/// time at each step. One run of each.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `load` - without rates.
/// * `only` - the one step to measure, to repeat it; all steps if not given.
fn load_test(setup: &Setup, load: &Load, only: Option<u64>) -> Result<Value> {
    let mut steps = Vec::new();
    for rate in only.map_or_else(|| STEPS.to_vec(), |rate| vec![rate]) {
        let step = match repeat(setup, &load.at(rate, PROBE_SECONDS), 1) {
            Ok(step) => step,
            // The steps before still count.
            Err(error) if !steps.is_empty() => {
                println!("  {rate} records/s could not be measured: {error:#}");
                steps.push(json!({ "rate": rate, "error": format!("{error:#}") }));
                break;
            }
            Err(error) => return Err(error),
        };
        let sustained = step.kept_up && step.runs.iter().all(keeps_up);
        println!(
            "  {rate} records/s: {}",
            if sustained {
                "sustained"
            } else {
                "not sustained"
            }
        );
        steps.push(json!({ "rate": rate, "sustained": sustained, "result": step }));
        if !sustained {
            break;
        }
    }
    Ok(json!(steps))
}

/// Whether the engine sustained the rate of a run (Karimov et al., definition 5).
///
/// # Arguments
///
/// * `run` - what was measured.
fn keeps_up(run: &Measured) -> bool {
    !run.gave_up && run.latency_slope <= MOST_SLOPE && run.waiting_seconds <= MOST_WAITING
}

/// The engine works through a backlog, with small and with large windows.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `options` - how often each is measured, and whether windows are a duration.
fn catch_up(setup: &Setup, options: &Options) -> Result<Value> {
    let mut windows = Vec::new();
    // With a duration, the records have to be spread over several windows.
    let loads = match options.window {
        Some(Window::Duration(_)) => [Window::Duration(1000), Window::Duration(10_000)]
            .map(|window| (window, BACKLOG_RATE, BACKLOG_SECONDS)),
        _ => [Window::Count(1000), Window::Count(100_000)].map(|window| (window, 1_500_000, 1)),
    };
    for (window, rate, seconds) in loads {
        let size = match window {
            Window::Count(size) => json!(size),
            Window::Duration(millis) => json!(format!("{} s", millis / 1000)),
        };
        let load = Load {
            window,
            ..Load::default()
        }
        .at(rate, seconds);
        let measured: Vec<CaughtUp> = (0..options.runs.max(1))
            .map(|_| setup.catch_up(&load))
            .collect::<Result<_>>()?;
        let rate = Spread::of(measured.iter().map(|run| run.rate));
        let peak_mib = Spread::of(measured.iter().map(|run| run.peak_mib));
        let started = Spread::of(measured.iter().map(|run| run.rate_once_started));
        let first = Spread::of(measured.iter().map(|run| run.first_result_seconds));
        println!(
            "  catching up, window {size}: {:.0} records/s ({:.0} after the first result, which \
             took {:.1} s), peak {:.0} MiB",
            rate.median, started.median, first.median, peak_mib.median
        );
        windows.push(json!({
            "window": size,
            "rate": rate,
            "rate_once_started": started,
            "first_result_seconds": first,
            "peak_mib": peak_mib,
        }));
    }
    Ok(json!(windows))
}

/// Measures one step of the search. A late generator says nothing about the engine, so such a run
/// is repeated.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `step` - the load of the step.
/// * `rate` - its records per second.
fn tried(setup: &Setup, step: &Load, rate: u64) -> Result<Measured> {
    let mut run = setup.paced(step, WARM_UP)?;
    for _ in 0..MOST_VOID {
        if run.generator_late_ms <= MOST_LATE_MS {
            break;
        }
        println!(
            "  {rate} records/s: void, the generator fell {} ms behind",
            run.generator_late_ms
        );
        run = setup.paced(step, WARM_UP)?;
    }
    Ok(run)
}

/// Bisects for the highest rate at which the latency does not keep growing (Karimov et al.,
/// definition 5).
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `load` - without rates.
/// * `most` - the upper bound of the search; measured with a backlog if not given.
fn search(setup: &Setup, load: &Load, most: Option<u64>) -> Result<Search> {
    let ceiling = setup.ceiling(load)?;
    println!("  generator and broker alone: {ceiling:.0} records/s");
    let catch_up = match (most, load.window) {
        (Some(_), _) => None,
        (None, Window::Count(_)) => Some(setup.catch_up(&load.at(3_000_000, 1))?.rate),
        // What a tool needs to start says nothing about its rate, and some hold results back, so
        // the search starts above the figure.
        (None, Window::Duration(_)) => {
            let run = setup.catch_up(&load.at(BACKLOG_RATE, BACKLOG_SECONDS))?;
            Some(1.5 * run.rate.max(run.rate_once_started))
        }
    };
    if let Some(rate) = catch_up {
        println!("  engine on a backlog, highest rate to try: {rate:.0} records/s");
    }
    let thousands = |rate: f64| {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a rate is positive and small"
        )]
        let rate = rate as u64;
        rate / 1000 * 1000
    };
    // A given bound may be above the ceiling, which is a short burst: the schedule of the
    // generator shows whether a rate could be tried.
    let below = most.unwrap_or_else(|| thousands(catch_up.map_or(ceiling, |c| c.min(ceiling))));
    println!("  searching below {below} records/s");
    let (mut low, mut high) = (0, below);
    let mut probes = Vec::new();
    let mut bounded_by_driver = false;
    while float(high - low) > 0.05 * float(high) {
        let rate = (low + high) / 2000 * 1000;
        if rate == low {
            break;
        }
        let step = Load {
            give_up_after: Some(GIVE_UP_SECONDS),
            ..load.at(rate, PROBE_SECONDS)
        };
        let run = match tried(setup, &step, rate) {
            Ok(run) => run,
            // For example the broker dropped records that a tool far behind had not read.
            Err(error) => {
                println!("  {rate} records/s: not sustained ({error:#})");
                probes.push(Probe {
                    rate,
                    sustained: false,
                    latency_slope: 0.0,
                    waiting_seconds: 0.0,
                    generator_late_ms: 0,
                    gave_up: true,
                    error: Some(format!("{error:#}")),
                });
                high = rate;
                bounded_by_driver = false;
                continue;
            }
        };
        let late = run.generator_late_ms > MOST_LATE_MS;
        let sustained = !late && keeps_up(&run);
        println!(
            "  {rate} records/s: {} (latency +{:.1} ms/s, {:.2} s waiting, generator {} ms late)",
            if sustained {
                "sustained"
            } else {
                "not sustained"
            },
            run.latency_slope,
            run.waiting_seconds,
            run.generator_late_ms
        );
        probes.push(Probe {
            rate,
            sustained,
            latency_slope: run.latency_slope,
            waiting_seconds: run.waiting_seconds,
            generator_late_ms: run.generator_late_ms,
            gave_up: run.gave_up,
            error: None,
        });
        if sustained {
            low = rate;
        } else {
            high = rate;
            bounded_by_driver = late;
        }
    }
    ensure!(low > 0, "no rate was sustained");
    Ok(Search {
        ceiling,
        catch_up,
        below,
        probes,
        rate: low,
        // With a given bound: no rate was refused, so the engine may sustain more.
        bounded_by_broker: match most {
            Some(most) => high == most,
            None => float(low) > BROKER_BOUND * ceiling,
        },
        bounded_by_driver,
    })
}

/// The reference load with windows of different sizes and lengths.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `options` - whether to try durations only.
/// * `rate` - records per second.
fn windows(setup: &Setup, options: &Options, rate: u64) -> Result<Value> {
    let mut measured = Vec::new();
    let durations = [
        ("1 s", Window::Duration(1000)),
        ("10 s", Window::Duration(10_000)),
        ("60 s", Window::Duration(60_000)),
    ];
    let all = [
        ("1000 records", Window::Count(1000)),
        ("100000 records", Window::Count(100_000)),
        ("1000000 records", Window::Count(1_000_000)),
        ("8 s", Window::Duration(8000)),
        ("60 s", Window::Duration(60_000)),
    ];
    let windows: &[_] = match options.window {
        Some(Window::Duration(_)) => &durations,
        _ => &all,
    };
    for &(name, window) in windows {
        println!("  window of {name}");
        let load = Load {
            window,
            ..Load::default()
        };
        let runs = repeat(setup, &load.at(rate, SECONDS), 1)?;
        measured.push(json!({ "window": name, "result": runs }));
    }
    Ok(json!(measured))
}

/// Latency over the seconds of one phase: mean and largest.
///
/// # Arguments
///
/// * `run` - with its time series.
/// * `from` - first second of the phase.
/// * `to` - the second after its last.
fn phase_latency(run: &Measured, from: u64, to: u64) -> Value {
    let values: Vec<f64> = run
        .series
        .iter()
        .filter(|second| (from..to).contains(&second.at) && second.latency_ms > 0.0)
        .map(|second| second.latency_ms)
        .collect();
    json!({
        "mean_ms": values.iter().sum::<f64>() / float(values.len().max(1) as u64),
        "worst_second_ms": values.iter().copied().fold(0.0, f64::max),
    })
}

/// A load that drops to a third and comes back (Karimov et al., experiment 5).
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `base` - the load, without rates.
/// * `sustained` - the sustainable rate.
fn fluctuating(setup: &Setup, base: &Load, sustained: u64) -> Result<Value> {
    let high = Phase {
        seconds: 40,
        rate: sustained * 70 / 100,
    };
    let low = Phase {
        seconds: 40,
        rate: sustained * 23 / 100,
    };
    let load = Load {
        phases: vec![high, low, high],
        ..base.clone()
    };
    let run = setup.paced(&load, 0)?;
    let phases = [
        phase_latency(&run, 10, 40),
        phase_latency(&run, 40, 80),
        phase_latency(&run, 80, 120),
    ];
    println!("  latency by phase: {phases:?}");
    Ok(json!({ "rates": [high.rate, low.rate, high.rate], "phases": phases, "run": run }))
}

/// More than the engine sustains for a while, then half of it: how long until it has caught up.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `base` - the load, without rates.
/// * `sustained` - the sustainable rate.
fn overload(setup: &Setup, base: &Load, sustained: u64) -> Result<Value> {
    const OVERLOAD_SECONDS: u32 = 20;
    let over = Phase {
        seconds: OVERLOAD_SECONDS,
        rate: sustained * 3 / 2,
    };
    let under = Phase {
        seconds: 60,
        rate: sustained / 2,
    };
    let load = Load {
        phases: vec![over, under],
        ..base.clone()
    };
    let run = setup.paced(&load, 0)?;
    let from = u64::from(OVERLOAD_SECONDS);
    // Caught up: no more waiting than one second of records, and the open windows. For windows of
    // a duration, two seconds: other tools publish a second or so after a window ends, always.
    let settled = match base.window {
        Window::Count(_) => under.rate + 3000,
        Window::Duration(millis) => under.rate * (2000 + millis) / 1000,
    };
    let recovered = run
        .series
        .iter()
        .find(|second| second.at >= from && second.waiting <= settled)
        .map(|second| second.at - from);
    let worst = run
        .series
        .iter()
        .map(|second| second.latency_ms)
        .fold(0.0, f64::max);
    println!("  overload: worst second {worst:.0} ms, caught up after {recovered:?} s");
    Ok(json!({
        "rates": [over.rate, under.rate],
        "worst_second_ms": worst,
        "caught_up_after_seconds": recovered,
        "run": run,
    }))
}

/// The sustainable rate on 2, 4 and 8 cores (Stream `DaQ`, section 5.1).
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
fn scaling(setup: &Setup) -> Result<Value> {
    ensure!(
        cfg!(target_os = "linux"),
        "scaling holds the engine to some cores with taskset, which needs Linux"
    );
    let mut measured = Vec::new();
    for cores in [2, 4, 8] {
        println!("  {cores} cores");
        let load = Load {
            cores: Some(cores),
            partitions: 8,
            pipelines: 4,
            ..Load::default()
        };
        let found = search(setup, &load, None)?;
        let full = repeat(setup, &load.at(found.rate, SECONDS), 1)?;
        measured.push(json!({ "cores": cores, "search": found, "at_100_percent": full }));
    }
    Ok(json!(measured))
}
