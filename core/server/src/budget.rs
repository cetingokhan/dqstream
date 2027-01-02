// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The memory budget: what the settings of all pipelines can need, added up before they start.
//!
//! The sum is an estimate of the most, worked out from the settings and from what providers say
//! about themselves. It refuses a start, and limits nothing afterwards. What it leaves out is
//! listed in `docs/running.md`.

use std::{fmt::Write as _, num::NonZeroU64};

use dqstream_processor::Footprint;
use dqstream_sdk::{Error, Output, Source};
use tracing::{info, warn};

use crate::{
    extras::{Extra, QUEUE, Receiver},
    metrics::Shape,
};

/// What the program takes before the pipelines hold anything: code, threads and idle clients.
/// Not derived but rounded up from measured peaks of one pipeline at a steady load, 12 to 19 MiB,
/// see `docs/benchmarks.md`.
const PROGRAM: u64 = 16 * MIB;

/// Bytes in a MiB.
const MIB: u64 = 1024 * 1024;

/// Most partitions a budget is tried with.
const MOST_LANES: usize = 100_000;

/// One pipeline, as far as it matters for memory.
pub(crate) struct Pipeline<'a> {
    /// Its name.
    pub name: &'a str,
    /// Where its records come from: a source for each worker. At least one.
    pub sources: Vec<&'a dyn Source>,
    /// The sinks it waits for.
    pub outputs: &'a [(String, Box<dyn Output>)],
    /// The sinks and notifiers it does not wait for, each with a queue.
    pub extras: &'a [Extra],
    /// What the processor of a worker can hold.
    pub footprint: Footprint,
    /// Its series, if metrics are served.
    pub metrics: Option<&'a Shape>,
}

/// What a pipeline can need, in bytes, by what holds it.
struct Needs {
    /// Records read ahead by the source.
    source: u64,
    /// What the sinks hold besides the results.
    sinks: u64,
    /// Open windows and alert counters.
    windows: u64,
    /// Results on their way to the sinks, queued ones included.
    results: u64,
    /// The series of `/metrics` and the copies of the response text.
    metrics: u64,
}

impl Needs {
    /// All of it.
    fn total(&self) -> u64 {
        self.source
            .saturating_add(self.sinks)
            .saturating_add(self.windows)
            .saturating_add(self.results)
            .saturating_add(self.metrics)
    }
}

/// What an optional sink or a notifier says it holds.
///
/// # Arguments
///
/// * `receiver` - the sink or notifier.
fn held(receiver: &Receiver) -> Option<usize> {
    match receiver {
        Receiver::Output(output) => output.memory_bound(),
        Receiver::Notifier(notifier) => notifier.memory_bound(),
    }
}

impl Pipeline<'_> {
    /// What the pipeline can need while it reads `lanes` partitions, divided among its workers.
    ///
    /// # Arguments
    ///
    /// * `lanes` - how many partitions it reads. With fewer than workers, each has one all the same.
    fn needs(&self, lanes: usize) -> Needs {
        let workers = self.sources.len();
        let lanes = lanes.max(workers);
        let (mut source, mut results) = (0_u64, 0_u64);
        for (at, reads) in self.sources.iter().enumerate() {
            let own = lanes / workers + usize::from(at < lanes % workers);
            source = source.saturating_add(reads.memory_bound(own).unwrap_or_default() as u64);
            results = results.saturating_add(self.footprint.results(own));
        }
        let optional = self.extras.iter().filter_map(|extra| held(&extra.receiver));
        let sinks = self
            .outputs
            .iter()
            .filter_map(|(_, output)| output.memory_bound())
            .chain(optional)
            .fold(0_usize, usize::saturating_add);
        // The batch and the copy a sink writes it into; and for each queue, the batches it
        // holds and the one being delivered. Queues share batches, but may lag apart.
        let batches = 2 + (QUEUE as u64 + 1) * self.extras.len() as u64;
        Needs {
            source,
            sinks: sinks as u64,
            windows: self.footprint.open_windows(lanes),
            results: results.saturating_mul(batches),
            // Once for the pipeline: its workers share the series.
            metrics: self.metrics.map_or(0, |shape| shape.bytes(lanes)),
        }
    }

    /// The parts of the pipeline whose memory is not known, so that the estimate lacks it.
    fn unknown(&self) -> Vec<String> {
        let mut unknown: Vec<String> = self
            .footprint
            .unknown_checks()
            .iter()
            .map(|kind| format!("check {kind}"))
            .collect();
        if self
            .sources
            .iter()
            .any(|source| source.memory_bound(1).is_none())
        {
            unknown.push("source".into());
        }
        for (place, output) in self.outputs {
            if output.memory_bound().is_none() {
                unknown.push(place.clone());
            }
        }
        for extra in self.extras {
            if held(&extra.receiver).is_none() {
                unknown.push(extra.label.clone());
            }
        }
        unknown
    }
}

/// What all pipelines can need, each reading `lanes` partitions and at least one for each worker.
///
/// # Arguments
///
/// * `pipelines` - the pipelines.
/// * `lanes` - partitions of each.
fn total(pipelines: &[Pipeline<'_>], lanes: usize) -> u64 {
    pipelines.iter().fold(PROGRAM, |sum, pipeline| {
        sum.saturating_add(pipeline.needs(lanes).total())
    })
}

/// Bytes as MiB, rounded up.
///
/// # Arguments
///
/// * `bytes` - how many.
fn mib(bytes: u64) -> u64 {
    bytes.div_ceil(MIB)
}

/// Holds the estimate against the budget and returns how many partitions each pipeline may read
/// within it, at least 1.
///
/// The number of partitions is not known before reading, so the start is refused only if the
/// budget does not hold one partition for every worker.
///
/// # Arguments
///
/// * `budget_mib` - the budget.
/// * `pipelines` - the pipelines that are about to run.
///
/// # Errors
///
/// Returns [`Error::Config`], saying what needs how much, if the settings do not fit.
pub(crate) fn check(budget_mib: NonZeroU64, pipelines: &[Pipeline<'_>]) -> Result<usize, Error> {
    let budget = budget_mib.get().saturating_mul(MIB);
    let least = total(pipelines, 1);
    if least > budget {
        let mut parts = format!("program {} MiB", mib(PROGRAM));
        for pipeline in pipelines {
            let needs = pipeline.needs(1);
            // Writing to a `String` cannot fail.
            let _ = write!(
                parts,
                "; pipeline '{}' {} MiB (source {}, sinks {}, open windows {}, results {}, \
                 metrics {})",
                pipeline.name,
                mib(needs.total()),
                mib(needs.source),
                mib(needs.sinks),
                mib(needs.windows),
                mib(needs.results),
                mib(needs.metrics),
            );
        }
        return Err(Error::Config(format!(
            "memory_budget_mib is {budget_mib}, but with one partition for each worker the \
             settings can need {} MiB by estimate: {parts}. Raise the budget or lower what needs \
             the most; see docs/running.md, \"Memory budget\"",
            mib(least)
        )));
    }

    // The estimate grows with the partitions, so the most that fit is found by halving. Alert
    // counters sharing their total can make it dip a little, and the figure be off by a few.
    let (mut fits, mut too_many) = (1, MOST_LANES + 1);
    while too_many - fits > 1 {
        let middle = fits + (too_many - fits) / 2;
        if total(pipelines, middle) <= budget {
            fits = middle;
        } else {
            too_many = middle;
        }
    }

    for pipeline in pipelines {
        let unknown = pipeline.unknown();
        if !unknown.is_empty() {
            warn!(
                pipeline = pipeline.name,
                parts = %unknown.join(", "),
                "Not in the memory estimate: these do not say what they hold"
            );
        }
    }
    info!(
        budget_mib = budget_mib.get(),
        estimate_mib = mib(least),
        partitions_that_fit = fits,
        "The settings fit in the memory budget by estimate; it is not enforced"
    );
    Ok(fits)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use dqstream_processor::{CheckSpec, Processor, TargetSpec, ViolationSettings, WindowLimits};
    use dqstream_sdk::{
        BoxFuture, Check, CheckResult, Error, Observation, Outcome, Output, RecordHandler,
        RecordVerdict, Severity, Source, Status,
    };

    use super::{MIB, Pipeline, check, total};
    use crate::metrics::Shape;

    /// A check that says it holds 1 MiB.
    struct Heavy;

    impl Check for Heavy {
        fn observe(&mut self, _: Observation<'_>) -> RecordVerdict {
            RecordVerdict::Pass
        }

        fn finish(&mut self) -> Outcome {
            Outcome {
                status: Status::Passed,
                severity: Severity::Info,
                observed: None,
                threshold: None,
                message: String::new(),
                details: serde_json::Map::new(),
            }
        }

        fn memory_bound(&self, _: u64) -> Option<usize> {
            Some(1024 * 1024)
        }
    }

    /// A source that says nothing about its memory.
    struct Silent;

    impl Source for Silent {
        fn stream(&self) -> &'static str {
            "orders"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            _: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async { Ok(0) })
        }

        fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A sink that says it holds more than any machine has.
    struct Endless;

    impl Output for Endless {
        fn memory_bound(&self) -> Option<usize> {
            Some(usize::MAX)
        }

        fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A processor of one [`Heavy`] check.
    fn heavy() -> Processor {
        let spec = CheckSpec {
            name: "heavy".into(),
            kind: "heavy".into(),
            violations: ViolationSettings::default(),
            alert_after: None,
            build: Box::new(|| Ok(Box::new(Heavy))),
        };
        let target = TargetSpec {
            field: "amount".into(),
            path: "$.amount".into(),
            checks: vec![spec],
        };
        let limits = WindowLimits {
            records: Some(10_000),
            ..WindowLimits::default()
        };
        Processor::new("budget", "orders", limits, vec![target]).expect("a configuration")
    }

    #[test]
    fn bounds_too_large_to_add_up_are_refused() {
        let outputs: Vec<(String, Box<dyn Output>)> = vec![
            ("sink 1".into(), Box::new(Endless)),
            ("sink 2".into(), Box::new(Endless)),
        ];
        let processor = heavy();
        let pipelines = [Pipeline {
            name: "budget",
            sources: vec![&Silent],
            outputs: &outputs,
            extras: &[],
            footprint: processor.footprint(10_000).expect("the check builds"),
            metrics: None,
        }];

        assert!(total(&pipelines, 1) >= usize::MAX as u64);
        assert!(check(NonZeroU64::new(1024).expect("not zero"), &pipelines).is_err());
    }

    /// The series of a pipeline with this many checks.
    fn series(checks: usize) -> Shape {
        let mut shape = Shape::new("budget");
        for check in 0..checks {
            shape.check("amount", &format!("check_{check}"));
        }
        shape
    }

    #[test]
    fn counts_the_series_when_metrics_are_served() {
        let processor = heavy();
        let pipeline = |metrics| {
            [Pipeline {
                name: "budget",
                sources: vec![&Silent],
                outputs: &[],
                extras: &[],
                footprint: processor.footprint(10_000).expect("the check builds"),
                metrics,
            }]
        };
        let mib = |n| NonZeroU64::new(n).expect("not zero");

        // Fewer partitions fit: each takes its series as well.
        let few = series(200);
        let without = check(mib(64), &pipeline(None)).expect("it fits");
        let with = check(mib(64), &pipeline(Some(&few))).expect("it fits");
        assert!(with < without, "{with} and {without}");
        assert!(total(&pipeline(Some(&few)), with) <= 64 * MIB);
        assert!(total(&pipeline(Some(&few)), with + 1) > 64 * MIB);

        // What fits without them is refused with them, and the message says why.
        let many = series(5000);
        assert!(check(mib(24), &pipeline(None)).is_ok());
        let refused = check(mib(24), &pipeline(Some(&many))).map_err(|e| e.to_string());
        assert!(
            matches!(&refused, Err(e) if e.contains("metrics")),
            "{refused:?}"
        );
    }

    #[test]
    fn says_how_many_partitions_fit_and_refuses_when_none_does() {
        let processor = heavy();
        let pipelines = [Pipeline {
            name: "budget",
            sources: vec![&Silent],
            outputs: &[],
            extras: &[],
            footprint: processor.footprint(10_000).expect("the check builds"),
            metrics: None,
        }];
        let mib = |n| NonZeroU64::new(n).expect("not zero");

        let fits = check(mib(64), &pipelines).expect("it fits");

        // 48 MiB are left beside the program, and each partition takes a little over 1 MiB.
        assert!((40..48).contains(&fits), "{fits}");
        assert!(total(&pipelines, fits) <= 64 * MIB);
        assert!(total(&pipelines, fits + 1) > 64 * MIB);
        assert_eq!(pipelines[0].unknown(), ["source"]);
        let refused = check(mib(16), &pipelines).map_err(|e| e.to_string());
        assert!(
            matches!(&refused, Err(e) if e.contains("pipeline 'budget'")),
            "{refused:?}"
        );
    }
    #[test]
    fn counts_what_each_worker_reads_ahead_and_a_batch_of_each() {
        /// Reads ahead 8 MiB, and 1 MiB more for each partition.
        struct Ahead;

        impl Source for Ahead {
            fn stream(&self) -> &'static str {
                "orders"
            }

            fn memory_bound(&self, lanes: usize) -> Option<usize> {
                Some((8 + lanes) * 1024 * 1024)
            }

            fn poll<'a>(
                &'a mut self,
                _: usize,
                _: &'a mut dyn RecordHandler,
            ) -> BoxFuture<'a, Result<usize, Error>> {
                Box::pin(async { Ok(0) })
            }

            fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
        }

        let processor = heavy();
        let needs = |workers: usize, lanes| {
            let pipeline = Pipeline {
                name: "budget",
                sources: (0..workers).map(|_| &Ahead as &dyn Source).collect(),
                outputs: &[],
                extras: &[],
                footprint: processor.footprint(10_000).expect("the check builds"),
                metrics: None,
            };
            pipeline.needs(lanes)
        };

        assert_eq!(needs(1, 7).source, (8 + 7) * MIB);
        assert_eq!(needs(3, 7).source, (3 * 8 + 7) * MIB, "7 partitions once");
        assert_eq!(needs(3, 7).windows, needs(1, 7).windows);
        assert!(needs(3, 7).results > needs(1, 7).results);
        assert_eq!(needs(3, 1).total(), needs(3, 3).total(), "one for each");
    }
}
