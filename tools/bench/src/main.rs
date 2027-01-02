// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Benchmarks of `dqstream`: a driver that generates records, checks every result and measures
//! from outside. Run with `cargo xtask bench`; see `docs/benchmarks.md`.

mod checks;
mod core_speed;
mod engine;
mod expect;
mod kafka;
mod records;
mod run;
mod scenario;
mod schedule;
mod shapes;
mod stats;
mod tool;

use std::{
    cell::Cell,
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::{
    checks::Checks,
    engine::Metrics,
    expect::Window,
    kafka::Broker,
    run::{KEPT_GIB, Setup},
    scenario::Options,
    tool::{Limits, Tool},
};

/// Printed for arguments that are not understood.
const USAGE: &str = "usage: cargo xtask bench [-- <command>]

  (none)     core, then the reference and catch-up scenarios
  core       time per record of extraction and checks, without Kafka: null_ratio alone, with
             each other check added to it, and with all of them
  scenario <name>... [--runs <n>] [--rate <records/s>] [--checks <set>] [--report <file>]
             [--max-rss-mib <n>] [--keep-gib <n>] [--commit <hash>]
             [--window <seconds>] [--window-records <n>] [--load <records/s>] [--most <records/s>]
             [--tool <name> --cores <n> --memory-mib <n>] [--processes <n>]
             [--metrics <off|on|scraped>]
             measure the dqstream binary against the Kafka at KAFKA_BOOTSTRAP_SERVERS
             (default localhost:9092); names: core, all, smoke, load, reference, soak,
             catch-up, sustainable, windows, skew, fluctuating, overload, dense, scaling
             --checks: null_ratio (default), all (those below without psi_drift), or
             null_ratio plus one of duplicate_ratio, text_pattern, numeric_statistics, psi_drift,
             value_type, schema_drift, on every field the check reads; compared is all with a limit on each statistic
             --window: windows of this many seconds instead of 1,000 records
             --window-records: windows of this many records instead of 1,000
             --load: rate of reference and windows instead of 100,000, or the one step of load
             --most: sustainable searches below this rate, not below what a backlog shows
             --tool: dqstream (default), deequ, streamdaq, flink or arroyo, held to --cores processors and
             --memory-mib of memory; needs the container of ./dqdev compare
             --processes: that many of dqstream in one consumer group, all within the limits
             --metrics: on sets the metrics address of dqstream, scraped also reads it once a
             second; off (default) leaves it unset. Not with --processes or another tool
             --max-rss-mib: fail a scenario in which dqstream reaches more than n MiB of resident
             memory in a run (core has no engine to measure)
             --keep-gib: the broker keeps about n GiB of the input topics in a paced run
             (default 12); lower it for a broker whose data is in memory. Records that are
             dropped before they are read make the run fail";

/// What the command line asks for.
#[derive(Debug, Default)]
struct Request {
    /// Scenarios, in the order they run.
    scenarios: Vec<String>,
    /// How they run.
    options: Options,
    /// The checks of every field in the scenarios.
    checks: Checks,
    /// Where the figures are written as JSON.
    report: Option<PathBuf>,
    /// Most peak memory of `dqstream` in a run, in MiB; a run above it fails.
    max_rss_mib: Option<u64>,
    /// Input data the broker keeps in a paced run, in GiB.
    kept_gib: Option<u64>,
    /// Commit that is measured, noted in the report.
    commit: Option<String>,
    /// What is measured.
    tool: Tool,
    /// Processors it may use.
    cores: Option<usize>,
    /// Memory it may use, in MiB.
    memory_mib: Option<u64>,
    /// Processes of `dqstream` that share the work; one if not given.
    processes: Option<usize>,
    /// Whether `dqstream` serves metrics, and whether they are scraped.
    metrics: Metrics,
}

/// Reads the command line; `None` if it is not understood.
///
/// # Arguments
///
/// * `args` - the command line without the program name.
fn parse(args: &[String]) -> Option<Request> {
    let mut request = Request::default();
    request.options.runs = 1;
    let mut args = args.iter();
    match args.next().map(String::as_str) {
        None => {
            request.scenarios = ["core", "reference", "catch-up"].map(String::from).into();
            return Some(request);
        }
        Some("core") => request.scenarios.push("core".into()),
        Some("scenario") => {}
        Some(_) => return None,
    }
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--runs" => request.options.runs = args.next()?.parse().ok()?,
            "--rate" => request.options.rate = Some(args.next()?.parse().ok()?),
            "--checks" => request.checks = Checks::parse(args.next()?)?,
            "--report" => request.report = Some(args.next()?.into()),
            "--max-rss-mib" => request.max_rss_mib = Some(args.next()?.parse().ok()?),
            "--keep-gib" => {
                request.kept_gib = Some(args.next()?.parse().ok().filter(|gib| *gib > 0)?);
            }
            "--tool" => request.tool = Tool::parse(args.next()?)?,
            "--cores" => request.cores = Some(args.next()?.parse().ok().filter(|n| *n > 0)?),
            "--memory-mib" => request.memory_mib = Some(args.next()?.parse().ok()?),
            "--processes" => {
                request.processes = Some(args.next()?.parse().ok().filter(|n| *n > 0)?);
            }
            "--metrics" => request.metrics = Metrics::parse(args.next()?)?,
            "--load" => request.options.load = Some(args.next()?.parse().ok()?),
            "--most" => {
                request.options.most = Some(args.next()?.parse().ok().filter(|n| *n > 0)?);
            }
            "--window" => {
                let seconds: u64 = args.next()?.parse().ok().filter(|n| *n > 0)?;
                request.options.window = Some(Window::Duration(seconds * 1000));
            }
            "--window-records" => {
                let records: u64 = args.next()?.parse().ok().filter(|n| *n > 0)?;
                request.options.window = Some(Window::Count(records));
            }
            "--commit" => request.commit = Some(args.next()?.clone()),
            "all" => {
                request.scenarios.push("core".into());
                request.scenarios.extend(scenario::NAMES.map(String::from));
            }
            name if name == "core" || scenario::NAMES.contains(&name) => {
                request.scenarios.push(name.into());
            }
            _ => return None,
        }
    }
    // Limits come in a pair, and another tool is only measured with them.
    let limited = request.cores.is_some();
    let sound = limited == request.memory_mib.is_some()
        && (limited || request.tool == Tool::Dqstream)
        // Only a control group measures several processes together.
        && (request.processes.is_none() || limited && request.tool == Tool::Dqstream)
        // One address serves the metrics, and only of dqstream.
        && (request.metrics == Metrics::Off
            || request.processes.is_none() && request.tool == Tool::Dqstream)
        && !request.scenarios.is_empty();
    sound.then_some(request)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(request) = parse(&args) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    match measure(request) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

/// What the figures were measured on.
fn machine() -> Value {
    let memory_gib = fs::read_to_string("/proc/meminfo").ok().and_then(|text| {
        let line = text
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?;
        let kib: u64 = line.trim_end_matches("kB").trim().parse().ok()?;
        Some(kib >> 20)
    });
    json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "cores": std::thread::available_parallelism().map_or(0, std::num::NonZero::get),
        "memory_gib": memory_gib,
    })
}

/// The broker, the engine next to this program and a folder to run it in.
///
/// # Arguments
///
/// * `checks` - the checks of every field.
/// * `max_rss_mib` - most peak memory of the engine that a run may reach, in MiB.
/// * `kept_gib` - input data the broker keeps in a paced run, in GiB.
/// * `tool` - what is measured.
/// * `limits` - what it may use.
/// * `processes` - of `dqstream` that share the work.
/// * `metrics` - whether `dqstream` serves metrics, and whether they are scraped.
fn setup(
    checks: Checks,
    max_rss_mib: Option<u64>,
    kept_gib: u64,
    tool: Tool,
    limits: Option<Limits>,
    processes: usize,
    metrics: Metrics,
) -> Result<Setup> {
    let address =
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".into());
    let engine = std::env::current_exe()?.with_file_name("dqstream");
    ensure!(
        engine.is_file(),
        "{} is missing: build it with cargo build --release -p dqstream",
        engine.display()
    );
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let directory = std::env::temp_dir().join(format!("dqstream-bench-{stamp}"));
    fs::create_dir_all(&directory)?;
    Ok(Setup {
        broker: Broker { address },
        engine,
        directory,
        name: format!("bench-{stamp}"),
        runs: Cell::new(0),
        checks,
        max_rss_mib,
        kept_gib,
        tool,
        limits,
        processes,
        metrics,
    })
}

/// Runs what was asked for. The report is written after every scenario, so that a long run that
/// fails late keeps its earlier figures.
///
/// # Arguments
///
/// * `request` - the parsed command line.
fn measure(request: Request) -> Result<()> {
    let Request {
        scenarios,
        mut options,
        checks,
        report,
        max_rss_mib,
        kept_gib,
        commit,
        tool,
        cores,
        memory_mib,
        processes,
        metrics,
    } = request;
    let processes = processes.unwrap_or(1);
    let kept_gib = kept_gib.unwrap_or(KEPT_GIB);
    let limits = cores
        .zip(memory_mib)
        .map(|(cores, memory_mib)| Limits { cores, memory_mib });
    let mut document = json!({
        "date": jiff::Timestamp::now().to_string(),
        "commit": commit,
        "machine": machine(),
        "runs_per_headline_figure": options.runs,
        "checks": checks.name(),
        "max_rss_mib": max_rss_mib,
        "kept_gib": kept_gib,
        "tool": tool.name(),
        "processes": processes,
        "metrics": metrics.name(),
        "limits": limits.map(|limits| {
            json!({ "cores": limits.cores, "memory_mib": limits.memory_mib })
        }),
        "scenarios": {},
    });
    let mut started = None;
    let mut failed = Vec::new();
    for name in scenarios {
        println!("{name}");
        let value = if name == "core" {
            core_speed::run()
        } else {
            if started.is_none() {
                started = Some(setup(
                    checks,
                    max_rss_mib,
                    kept_gib,
                    tool,
                    limits,
                    processes,
                    metrics,
                )?);
            }
            let setup = started.as_ref().context("no setup")?;
            scenario::run(setup, &name, &mut options)
        };
        // One scenario that fails does not take the later ones with it.
        document["scenarios"][&name] = value.unwrap_or_else(|error| {
            let error = format!("{error:#}");
            eprintln!("error: scenario {name}: {error}");
            failed.push(name.clone());
            json!({ "error": error })
        });
        if let Some(report) = &report {
            write(report, &document)?;
        }
    }
    if let Some(setup) = started {
        fs::remove_dir_all(setup.directory)?;
    }
    ensure!(failed.is_empty(), "failed: {}", failed.join(", "));
    Ok(())
}

/// Writes the report.
///
/// # Arguments
///
/// * `file` - where to.
/// * `document` - the figures so far.
fn write(file: &Path, document: &Value) -> Result<()> {
    if let Some(folder) = file.parent() {
        fs::create_dir_all(folder)?;
    }
    fs::write(
        file,
        format!("{}\n", serde_json::to_string_pretty(document)?),
    )
    .with_context(|| format!("cannot write {}", file.display()))
}

#[cfg(test)]
mod tests {
    use super::{Checks, Metrics, Tool, Window, parse};

    fn line(text: &str) -> Vec<String> {
        text.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn runs_the_basic_measurements_without_arguments() {
        let request = parse(&line("")).expect("valid");
        assert_eq!(request.scenarios, ["core", "reference", "catch-up"]);
    }

    #[test]
    fn takes_scenarios_and_options() {
        let request =
            parse(&line("scenario reference overload --runs 5 --rate 9000")).expect("valid");
        assert_eq!(request.scenarios, ["reference", "overload"]);
        assert_eq!(
            (request.options.runs, request.options.rate),
            (5, Some(9000))
        );
    }

    #[test]
    fn takes_the_checks_of_the_fields() {
        let request = parse(&line("scenario reference --checks all")).expect("valid");
        assert_eq!(request.checks, Checks::ALL);
        let request = parse(&line("scenario reference")).expect("valid");
        assert_eq!(request.checks, Checks::NULL_RATIO);
        assert!(parse(&line("scenario reference --checks magic")).is_none());
    }

    #[test]
    fn takes_a_memory_limit_in_whole_mebibytes() {
        let request = parse(&line("scenario smoke --max-rss-mib 40")).expect("valid");
        assert_eq!(request.max_rss_mib, Some(40));
        let request = parse(&line("scenario smoke")).expect("valid");
        assert_eq!(request.max_rss_mib, None);
        for text in [
            "scenario smoke --max-rss-mib",
            "scenario smoke --max-rss-mib forty",
            "scenario smoke --max-rss-mib 40.5",
            "scenario smoke --max-rss-mib -1",
        ] {
            assert!(parse(&line(text)).is_none(), "{text}");
        }
    }

    #[test]
    fn takes_the_data_the_broker_keeps() {
        let request = parse(&line("scenario overload --keep-gib 6")).expect("valid");
        assert_eq!(request.kept_gib, Some(6));
        let request = parse(&line("scenario overload")).expect("valid");
        assert_eq!(request.kept_gib, None);
        assert!(parse(&line("scenario overload --keep-gib 0")).is_none());
        assert!(parse(&line("scenario overload --keep-gib")).is_none());
    }

    #[test]
    fn measures_another_tool_only_with_limits() {
        let request = parse(&line(
            "scenario load --tool deequ --cores 4 --memory-mib 6144 --window 1 --load 5000",
        ))
        .expect("valid");
        assert_eq!(request.tool, Tool::Deequ);
        assert_eq!((request.cores, request.memory_mib), (Some(4), Some(6144)));
        assert_eq!(request.options.window, Some(Window::Duration(1000)));
        assert_eq!(request.options.load, Some(5000));
        for text in [
            "scenario load --tool deequ",
            "scenario load --cores 4",
            "scenario load --tool other --cores 4 --memory-mib 6144",
            "scenario load --window 0",
        ] {
            assert!(parse(&line(text)).is_none(), "{text}");
        }
    }

    #[test]
    fn serves_metrics_only_from_one_process_of_dqstream() {
        let request = parse(&line("scenario reference")).expect("valid");
        assert_eq!(request.metrics, Metrics::Off);
        let request = parse(&line("scenario reference --metrics on")).expect("valid");
        assert_eq!(request.metrics, Metrics::On);
        let request = parse(&line(
            "scenario load --metrics scraped --cores 2 --memory-mib 512",
        ))
        .expect("valid");
        assert_eq!(request.metrics, Metrics::Scraped);
        for text in [
            "scenario reference --metrics",
            "scenario reference --metrics yes",
            "scenario load --metrics on --cores 2 --memory-mib 512 --processes 2",
            "scenario load --metrics on --tool flink --cores 2 --memory-mib 512",
        ] {
            assert!(parse(&line(text)).is_none(), "{text}");
        }
    }

    #[test]
    fn refuses_what_it_does_not_know() {
        for text in [
            "engine",
            "scenario",
            "scenario nothing",
            "scenario smoke --runs x",
        ] {
            assert!(parse(&line(text)).is_none(), "{text}");
        }
    }
}
