// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Time per record of the path every record takes, without a broker.

use std::{hint::black_box, sync::Arc, time::Instant};

use anyhow::{Result, ensure};
use dqstream_processor::{CheckSpec, Processor, TargetSpec, ViolationSettings, WindowLimits};
use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{Provider, Record, RecordHandler, Registry, Settings};
use serde_json::{Value, json};

use crate::{
    checks::{Checks, EXTRA},
    records::{RECORD_BYTES, Records, field_name},
    shapes,
};

/// Checked fields of each record.
const FIELDS: usize = 5;

/// Records of each run.
const RECORDS: u32 = 3_000_000;
/// Records a lane delivers in a row in the other shapes.
const LANE_RUN: u32 = 500;
/// Runs, of which the median is reported.
const RUNS: usize = 5;

/// Measures extraction and checks, and prints the time per record: with `null_ratio` alone,
/// with each other check added to it, and with all of them.
pub(crate) fn run() -> Result<Value> {
    println!(
        "core: {RECORD_BYTES} B records, {FIELDS} fields, window 1000, one thread, median of {RUNS} runs"
    );
    let records = Records::new(FIELDS);
    let reference = |number: u32| (number % 3, records.payload(0, u64::from(number)));
    let baseline = measure(Checks::NULL_RATIO, reference)?;
    let mut with = serde_json::Map::new();
    for set in EXTRA
        .iter()
        .filter_map(|kind| Checks::with(kind))
        .chain([Checks::ALL])
    {
        let nanos = measure(set, reference)?;
        println!(
            "    {:+.0} ns per record more than null_ratio alone",
            nanos[RUNS / 2] - baseline[RUNS / 2]
        );
        with.insert(set.name(), figures(&nanos));
    }
    Ok(json!({
        "nanoseconds_per_record": figures(&baseline),
        "with": with,
        "shapes": shapes()?,
    }))
}

/// Measures the other record shapes with `null_ratio` alone and with all checks. Each lane
/// delivers [`LANE_RUN`] records in a row, as one Kafka partition does.
fn shapes() -> Result<Value> {
    let mut report = serde_json::Map::new();
    for shape in shapes::ALL {
        println!("core, {} records:", shape.name());
        let payloads = shape.payloads();
        let source = |number: u32| {
            let index = usize::try_from(number).unwrap_or(0) % payloads.len();
            ((number / LANE_RUN) % 3, payloads[index].as_slice())
        };
        let mut sets = serde_json::Map::new();
        for set in [Checks::NULL_RATIO, Checks::ALL] {
            sets.insert(set.name(), figures(&measure(set, source)?));
        }
        report.insert(shape.name().into(), Value::Object(sets));
    }
    Ok(Value::Object(report))
}

/// The median and the range of the sorted times of the runs.
///
/// # Arguments
///
/// * `nanos` - nanoseconds per record of each run, sorted.
fn figures(nanos: &[f64]) -> Value {
    json!({ "median": nanos[RUNS / 2], "low": nanos[0], "high": nanos[RUNS - 1] })
}

/// Runs the records through a processor with these checks, several times.
///
/// # Arguments
///
/// * `checks` - the checks of every field.
/// * `source` - the lane and the bytes of record `n`.
///
/// # Returns
///
/// The nanoseconds per record of each run, sorted.
fn measure<'a>(checks: Checks, source: impl Fn(u32) -> (u32, &'a [u8])) -> Result<Vec<f64>> {
    let mut nanos = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let mut processor = processor(checks)?;
        let mut windows = 0;
        let start = Instant::now();
        for number in 0..RECORDS {
            let (lane, payload) = source(number);
            let record = Record::new(lane, u128::from(number), Some(black_box(payload)))
                .with_timestamp_ms(Some(i64::from(number)));
            // A failure is looked for after the run.
            let _ = processor.record(record);
            if number % 1000 == 999 {
                windows += black_box(processor.take_closed()).len();
            }
        }
        nanos.push(start.elapsed().as_secs_f64() * 1e9 / f64::from(RECORDS));
        ensure!(
            processor.take_failure().is_none() && windows > 0,
            "the run did not work"
        );
    }
    nanos.sort_by(f64::total_cmp);
    println!(
        "  {}: {:.0} ns per record, {:.0} records per second (runs: {:.0} to {:.0} ns)",
        checks.name(),
        nanos[RUNS / 2],
        1e9 / nanos[RUNS / 2],
        nanos[0],
        nanos[RUNS - 1]
    );
    Ok(nanos)
}

/// A processor with the checks of `checks` on each field, as the engine would build it.
///
/// # Arguments
///
/// * `checks` - the checks of every field.
fn processor(checks: Checks) -> Result<Processor> {
    let mut registry = Registry::default();
    StandardProvider.register(&mut registry)?;
    let registry = Arc::new(registry);
    let targets = (0..FIELDS)
        .map(|number| {
            let field = field_name(number);
            let specs = checks
                .of(number)
                .into_iter()
                .map(|(kind, config)| {
                    let registry = Arc::clone(&registry);
                    CheckSpec {
                        name: kind.into(),
                        kind: kind.into(),
                        violations: ViolationSettings::default(),
                        alert_after: None,
                        build: Box::new(move || {
                            registry.create_check(kind, &Settings::new(config.clone()))
                        }),
                    }
                })
                .collect();
            TargetSpec {
                path: format!("$.payload.{field}"),
                field,
                checks: specs,
            }
        })
        .collect();
    let limits = WindowLimits {
        records: Some(1000),
        ..WindowLimits::default()
    };
    Ok(Processor::new("bench", "bench", limits, targets)?)
}
