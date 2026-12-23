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
    kafka::Broker,
    run::{KEPT_GIB, Setup},
    scenario::Options,
};

/// Printed for arguments that are not understood.
const USAGE: &str = "usage: cargo xtask bench [-- <command>]

  (none)     core, then the reference and catch-up scenarios
  core       time per record of extraction and checks, without Kafka: null_ratio alone, with
             each other check added to it, and with all of them
  scenario <name>... [--runs <n>] [--rate <records/s>] [--checks <set>] [--report <file>]
             [--max-rss-mib <n>] [--keep-gib <n>] [--commit <hash>]
             measure the dqstream binary against the Kafka at KAFKA_BOOTSTRAP_SERVERS
             (default localhost:9092); names: core, all, smoke, reference, soak, catch-up,
             sustainable, windows, skew, fluctuating, overload, dense, scaling
             --checks: null_ratio (default), all (the first three below), or null_ratio plus
             one of duplicate_ratio, text_pattern, numeric_statistics, psi_drift, on every field
             the check reads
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
    (!request.scenarios.is_empty()).then_some(request)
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
fn setup(checks: Checks, max_rss_mib: Option<u64>, kept_gib: u64) -> Result<Setup> {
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
    } = request;
    let kept_gib = kept_gib.unwrap_or(KEPT_GIB);
    let mut document = json!({
        "date": jiff::Timestamp::now().to_string(),
        "commit": commit,
        "machine": machine(),
        "runs_per_headline_figure": options.runs,
        "checks": checks.name(),
        "max_rss_mib": max_rss_mib,
        "kept_gib": kept_gib,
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
                started = Some(setup(checks, max_rss_mib, kept_gib)?);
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
    use super::{Checks, parse};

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
