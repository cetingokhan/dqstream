// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The tools that can be measured, and what an adapter of another tool is told to do.
//!
//! An adapter is a program that makes another tool read the input topic and publish results in
//! our format. It lives in `tools/compare` and gets one argument: a JSON file with its work.

use std::{path::PathBuf, time::Duration};

use anyhow::{Result, ensure};
use serde_json::{Value, json};

use crate::{
    checks::{Checks, DRIFT, RECORD},
    expect::Window,
    records::field_name,
    run::Load,
};

/// A system under test.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Tool {
    /// The `dqstream` binary, with a pipeline file.
    #[default]
    Dqstream,
    /// Deequ on Spark Structured Streaming, through an adapter.
    Deequ,
    /// Stream `DaQ`, through an adapter.
    StreamDaq,
    /// Flink SQL on a standalone cluster, through an adapter.
    Flink,
    /// Arroyo SQL, through an adapter.
    Arroyo,
}

impl Tool {
    /// All of them.
    const ALL: [Self; 5] = [
        Self::Dqstream,
        Self::Deequ,
        Self::StreamDaq,
        Self::Flink,
        Self::Arroyo,
    ];

    /// Reads the name given on the command line.
    ///
    /// # Arguments
    ///
    /// * `name` - the text after `--tool`.
    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tool| tool.name() == name)
    }

    /// The name on the command line and in the report.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Dqstream => "dqstream",
            Self::Deequ => "deequ",
            Self::StreamDaq => "streamdaq",
            Self::Flink => "flink",
            Self::Arroyo => "arroyo",
        }
    }

    /// Where the comparison image keeps the adapter; `None` for `dqstream`, which needs none.
    pub(crate) fn adapter(self) -> Option<PathBuf> {
        (self != Self::Dqstream).then(|| PathBuf::from("/opt").join(self.name()).join("run"))
    }

    /// Time the tool gets to start and join its consumer group before the first record is due.
    pub(crate) fn join(self) -> Duration {
        match self {
            Self::Dqstream => Duration::from_secs(4),
            // A JVM or Python has to load first, or a cluster to start.
            Self::StreamDaq | Self::Flink | Self::Arroyo => Duration::from_secs(30),
            // Its adapter also runs on made-up records for a minute, until Java has compiled it.
            Self::Deequ => Duration::from_secs(100),
        }
    }
}

/// What a tool may use, enforced by a control group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    /// Processors, counted from the first one.
    pub cores: usize,
    /// Memory of all its processes, in MiB, without swap.
    pub memory_mib: u64,
}

/// The work of an adapter, as it is written to its file.
///
/// # Arguments
///
/// * `address` - of the broker.
/// * `inputs` - the topic to read; one.
/// * `results` - the topic to write to.
/// * `load` - fields and window.
/// * `checks` - of every field.
/// * `limits` - what the tool may use, so that it can be configured for it.
///
/// # Errors
///
/// Fails for what no adapter can do: several pipelines, or windows that are not a duration.
pub(crate) fn work(
    address: &str,
    inputs: &[String],
    results: &str,
    load: &Load,
    checks: Checks,
    limits: Limits,
) -> Result<Value> {
    ensure!(inputs.len() == 1, "an adapter runs one pipeline");
    let Window::Duration(window_ms) = load.window else {
        anyhow::bail!("other tools have no window of a number of records: give --window <seconds>");
    };
    let object = checks.drift(load.fields);
    // The adapters find the types where they find the names, in one look at the record.
    ensure!(
        object.is_some() || checks.of(0).iter().all(|(kind, _)| *kind != "value_type"),
        "other tools check value_type only together with {DRIFT}: give --checks compared"
    );
    let fields: Vec<Value> = (0..load.fields)
        .map(|field| {
            let checks: Vec<Value> = checks
                .of(field)
                .into_iter()
                .map(|(kind, config)| json!({ "kind": kind, "config": config }))
                .collect();
            json!({
                "name": field_name(field),
                "text": crate::records::holds_text(field),
                "checks": checks,
            })
        })
        .collect();
    Ok(json!({
        "brokers": address,
        "input": inputs[0],
        "results": results,
        "pipeline": "p0",
        "partitions": load.partitions,
        "window_ms": window_ms,
        "cores": limits.cores,
        "memory_mib": limits.memory_mib,
        "fields": fields,
        "object": object.map(|config| json!({
            "target": RECORD, "checks": [{ "kind": DRIFT, "config": config }],
        })),
    }))
}

#[cfg(test)]
mod tests {
    use super::{Limits, Tool, work};
    use crate::{checks::Checks, expect::Window, run::Load};

    const LIMITS: Limits = Limits {
        cores: 4,
        memory_mib: 6144,
    };

    #[test]
    fn knows_the_tools_by_name() {
        for tool in Tool::ALL {
            assert_eq!(Tool::parse(tool.name()), Some(tool));
        }
        assert_eq!(Tool::parse("other"), None);
        assert_eq!(Tool::Dqstream.adapter(), None);
    }

    #[test]
    fn tells_an_adapter_its_window_and_checks() {
        let load = Load {
            window: Window::Duration(1000),
            ..Load::default()
        };
        let checks = Checks::parse("compared").expect("a set");
        let inputs = ["in".to_string()];
        let work = work("broker", &inputs, "out", &load, checks, LIMITS).expect("possible");
        assert_eq!(work["window_ms"], 1000);
        assert_eq!(work["fields"][2]["name"], "currency");
        assert_eq!(work["fields"][2]["text"], true);
        assert_eq!(work["fields"][0]["checks"][2]["kind"], "numeric_statistics");
        assert_eq!(work["object"]["checks"][0]["kind"], "schema_drift");
    }

    #[test]
    fn refuses_what_the_other_tools_cannot_do() {
        let inputs = ["in".to_string()];
        let counted = Load::default();
        assert!(work("b", &inputs, "o", &counted, Checks::NULL_RATIO, LIMITS).is_err());
        let timed = Load {
            window: Window::Duration(1000),
            ..Load::default()
        };
        let types = Checks::parse("value_type").expect("a set");
        let error = work("b", &inputs, "o", &timed, types, LIMITS).expect_err("no names");
        assert!(error.to_string().contains("--checks compared"), "{error}");
    }
}
