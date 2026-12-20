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
pub(crate) const NAMES: [&str; 11] = [
    "smoke",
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
/// Length of a measured run in seconds; a quarter of it is warm-up.
const SECONDS: u32 = 160;
/// Share of a run that is warm-up, in percent (Karimov et al.).
const WARM_UP: u64 = 25;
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
}

/// The search for the sustainable rate.
#[derive(Debug, Serialize)]
struct Search {
    /// What generator and broker carry alone, in records per second.
    ceiling: f64,
    /// What the engine reaches on a backlog.
    catch_up: f64,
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
    let reference = Load::default();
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
        "reference" => json!(repeat(
            setup,
            &reference.at(REFERENCE, SECONDS),
            options.runs
        )?),
        "soak" => json!(repeat(setup, &reference.at(REFERENCE, 600), 1)?),
        "catch-up" => catch_up(setup, options.runs)?,
        "sustainable" => {
            let found = search(setup, &reference)?;
            options.rate = Some(found.rate);
            let full = reference.at(found.rate, SECONDS);
            let most = reference.at(found.rate * 9 / 10, SECONDS);
            json!({
                "search": found,
                "at_100_percent": repeat(setup, &full, options.runs)?,
                "at_90_percent": repeat(setup, &most, options.runs)?,
            })
        }
        "windows" => windows(setup)?,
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
        "fluctuating" => fluctuating(setup, rate(options)?)?,
        "overload" => overload(setup, rate(options)?)?,
        "dense" => {
            let dense = Load {
                pipelines: 8,
                partitions: 12,
                fields: 20,
                ..reference
            };
            let found = search(setup, &dense)?;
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

/// The engine works through a backlog, with small and with large windows.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `runs` - how often each is measured.
fn catch_up(setup: &Setup, runs: u32) -> Result<Value> {
    let mut windows = Vec::new();
    for size in [1000, 100_000] {
        let load = Load {
            window: Window::Count(size),
            ..Load::default()
        }
        .at(1_500_000, 1);
        let measured: Vec<CaughtUp> = (0..runs.max(1))
            .map(|_| setup.catch_up(&load))
            .collect::<Result<_>>()?;
        let rate = Spread::of(measured.iter().map(|run| run.rate));
        let peak_mib = Spread::of(measured.iter().map(|run| run.peak_mib));
        println!(
            "  catching up, window {size}: {:.0} records/s, peak {:.0} MiB",
            rate.median, peak_mib.median
        );
        windows.push(json!({ "window": size, "rate": rate, "peak_mib": peak_mib }));
    }
    Ok(json!(windows))
}

/// Bisects for the highest rate at which the latency does not keep growing (Karimov et al.,
/// definition 5).
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
/// * `load` - without rates.
fn search(setup: &Setup, load: &Load) -> Result<Search> {
    let ceiling = setup.ceiling(load)?;
    println!("  generator and broker alone: {ceiling:.0} records/s");
    let catch_up = setup.catch_up(&load.at(3_000_000, 1))?.rate;
    println!("  engine on a backlog: {catch_up:.0} records/s");
    let thousands = |rate: f64| {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a rate is positive and small"
        )]
        let rate = rate as u64;
        rate / 1000 * 1000
    };
    let (mut low, mut high) = (0, thousands(ceiling.min(catch_up)));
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
        let mut run = setup.paced(&step, WARM_UP)?;
        let mut void = 0;
        // A late generator says nothing about the engine: try again.
        while run.generator_late_ms > MOST_LATE_MS && void < MOST_VOID {
            void += 1;
            println!(
                "  {rate} records/s: void, the generator fell {} ms behind",
                run.generator_late_ms
            );
            run = setup.paced(&step, WARM_UP)?;
        }
        let late = run.generator_late_ms > MOST_LATE_MS;
        let sustained = !late
            && !run.gave_up
            && run.latency_slope <= MOST_SLOPE
            && run.waiting_seconds <= MOST_WAITING;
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
        probes,
        rate: low,
        bounded_by_broker: float(low) > BROKER_BOUND * ceiling,
        bounded_by_driver,
    })
}

/// The reference load with windows of different sizes and lengths.
///
/// # Arguments
///
/// * `setup` - broker, engine and working folder.
fn windows(setup: &Setup) -> Result<Value> {
    let mut measured = Vec::new();
    for (name, window) in [
        ("1000 records", Window::Count(1000)),
        ("100000 records", Window::Count(100_000)),
        ("1000000 records", Window::Count(1_000_000)),
        ("8 s", Window::Duration(8000)),
        ("60 s", Window::Duration(60_000)),
    ] {
        println!("  window of {name}");
        let load = Load {
            window,
            ..Load::default()
        };
        let runs = repeat(setup, &load.at(REFERENCE, SECONDS), 1)?;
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
/// * `sustained` - the sustainable rate.
fn fluctuating(setup: &Setup, sustained: u64) -> Result<Value> {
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
        ..Load::default()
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
/// * `sustained` - the sustainable rate.
fn overload(setup: &Setup, sustained: u64) -> Result<Value> {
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
        ..Load::default()
    };
    let run = setup.paced(&load, 0)?;
    let from = u64::from(OVERLOAD_SECONDS);
    // Caught up: no more waiting than one second of records, and the open windows.
    let recovered = run
        .series
        .iter()
        .find(|second| second.at >= from && second.waiting <= under.rate + 3000)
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
        let found = search(setup, &load)?;
        let full = repeat(setup, &load.at(found.rate, SECONDS), 1)?;
        measured.push(json!({ "cores": cores, "search": found, "at_100_percent": full }));
    }
    Ok(json!(measured))
}
