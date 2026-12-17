// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Time per record of the path every record takes, without a broker.

use std::{hint::black_box, sync::Arc, time::Instant};

use anyhow::{Result, ensure};
use dqstream_processor::{CheckSpec, Processor, TargetSpec, WindowLimits};
use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{Provider, Record, RecordHandler, Registry, Settings};

use crate::records::{self, FIELDS, RECORD_BYTES};

/// Records of each run.
const RECORDS: u32 = 3_000_000;
/// Runs, of which the median is reported.
const RUNS: usize = 5;

/// Measures extraction and checks, and prints the time per record.
pub(crate) fn run() -> Result<()> {
    let sample = records::sample();
    let mut nanos = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let mut processor = processor()?;
        let mut windows = 0;
        let start = Instant::now();
        for (number, payload) in (0..RECORDS).zip(sample.iter().cycle()) {
            processor.record(Record {
                lane: number % 3,
                position: u128::from(number),
                timestamp_ms: Some(i64::from(number)),
                payload: black_box(payload),
            });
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
    let median = nanos[RUNS / 2];
    println!(
        "core: {RECORD_BYTES} B records, {} fields, window 1000, one thread, median of {RUNS} runs",
        FIELDS.len()
    );
    println!(
        "  {median:.0} ns per record, {:.0} records per second (runs: {:.0} to {:.0} ns)",
        1e9 / median,
        nanos[0],
        nanos[RUNS - 1]
    );
    Ok(())
}

/// A processor with a `null_ratio` check on each field, as the engine would build it.
fn processor() -> Result<Processor> {
    let mut registry = Registry::default();
    StandardProvider.register(&mut registry)?;
    let registry = Arc::new(registry);
    let targets = FIELDS
        .iter()
        .map(|(field, path)| {
            let registry = Arc::clone(&registry);
            TargetSpec {
                field: (*field).into(),
                path: (*path).into(),
                checks: vec![CheckSpec {
                    name: "null_ratio".into(),
                    kind: "null_ratio".into(),
                    build: Box::new(move || {
                        let settings = serde_json::json!({ "max_null_ratio": 0.1 });
                        registry.create_check("null_ratio", &Settings::new(settings))
                    }),
                }],
            }
        })
        .collect();
    let limits = WindowLimits {
        records: Some(1000),
        ..WindowLimits::default()
    };
    Ok(Processor::new("bench", "bench", limits, targets)?)
}
