// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The result message, version 1 of the contract in `docs/contracts.md`.

use serde::{Deserialize, Serialize};

/// Value of `schema_version` in every result this SDK builds.
pub const RESULT_SCHEMA_VERSION: u32 = 1;

/// What a check decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// The value is within its limit.
    Passed,
    /// The value is outside its limit.
    Failed,
    /// The check could not decide.
    Error,
}

/// How much a result matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Nothing to do.
    Info,
    /// Worth a look.
    Warning,
    /// Needs attention.
    Critical,
}

/// Why a window ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CloseReason {
    /// It reached its record count.
    Count,
    /// A later record was beyond its time span.
    Duration,
    /// No record arrived for the idle timeout.
    Idle,
}

/// The records a result covers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Window {
    /// Topic or stream that was read.
    pub stream: String,
    /// Ordered part of the stream, such as a partition.
    pub lane: u32,
    /// Position of the first record covered.
    #[serde(with = "position")]
    pub first_position: u128,
    /// Position of the last record covered.
    #[serde(with = "position")]
    pub last_position: u128,
    /// How many records the window held.
    pub record_count: u64,
    /// RFC 3339, UTC.
    pub start_time: Option<String>,
    /// Latest record timestamp, in the same format as `start_time`.
    pub end_time: Option<String>,
    /// Why the window ended.
    pub close_reason: CloseReason,
}

/// Which configured check produced a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckId {
    /// Unique per target.
    pub name: String,
    /// The kind of check, as registered by its provider.
    pub kind: String,
}

/// What happened to the records of a window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Records {
    /// Records the check looked at.
    pub evaluated: u64,
    /// Records that could not be read.
    pub malformed: u64,
}

/// The records of a window that broke the rule of a check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Violations {
    /// How many records broke the rule, at least 1.
    pub count: u64,
    /// The first of them, in the order they were read, up to the configured limit. Shorter than
    /// `count` when the limit was reached, and empty unless the pipeline file sets a limit.
    pub records: Vec<Violation>,
}

/// One record that broke the rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Violation {
    /// Position of the record within the lane of the window.
    #[serde(with = "position")]
    pub position: u128,
    /// The value of the field, only if the pipeline file asks for values. `None` also for a
    /// record without the field, and for an object or a list, which are not kept. A field that
    /// holds `null` is `Some` of a JSON null.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub value: Option<serde_json::Value>,
    /// `value` is the beginning of a longer string.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// Reads a value that is there, so that `null` is told apart from no value at all.
///
/// # Arguments
///
/// * `deserializer` - reads the value.
fn present<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(deserializer).map(Some)
}

/// Where a check stands that alerts only after several failing windows in a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertState {
    /// Failing windows in a row of this check in the lane, up to and including this one. A
    /// window the check could not decide does not change it.
    pub consecutive_failures: u32,
    /// The check alerts: `consecutive_failures` is at least what the pipeline file asks for.
    /// Also on a window the check could not decide, which leaves the row as it is.
    pub firing: bool,
}

/// The outcome of one check on one field or record over one window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckResult {
    /// Version of the result contract.
    pub schema_version: u32,
    /// The same for the same window and check, so duplicates can be removed.
    pub id: String,
    /// Pipeline name from the configuration.
    pub pipeline: String,
    /// The records covered.
    pub window: Window,
    /// The configured field.
    pub target: String,
    /// The check that decided.
    pub check: CheckId,
    /// What it decided.
    pub status: Status,
    /// How much that matters.
    pub severity: Severity,
    /// The measured value, when the check has one.
    pub observed: Option<f64>,
    /// The limit it was compared with, when the check has one.
    pub threshold: Option<f64>,
    /// What happened to the records of the window.
    pub records: Records,
    /// The records that broke the rule; `None` if the check reported none, either because none
    /// did or because it judges no single record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub violations: Option<Violations>,
    /// Present on every result of a check that alerts only after several failing windows in a
    /// row, and on no other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alert: Option<AlertState>,
    /// One sentence for people; not to be parsed.
    pub message: String,
    /// Extra information; its content is not part of the contract.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// Positions are decimal strings, because JSON numbers cannot hold every value exactly.
mod position {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    /// Writes a position as a string.
    ///
    /// # Arguments
    ///
    /// * `value` - the position.
    /// * `serializer` - writes it.
    pub(super) fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    /// Reads a position from a string.
    ///
    /// # Arguments
    ///
    /// * `deserializer` - reads the string.
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<u128, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::{CheckResult, RESULT_SCHEMA_VERSION, Violation};

    #[test]
    fn a_null_value_is_told_apart_from_no_value() {
        for (written, value) in [
            (r#"{"position":"7"}"#, None),
            (
                r#"{"position":"7","value":null}"#,
                Some(serde_json::Value::Null),
            ),
        ] {
            let violation: Violation = serde_json::from_str(written).expect("a violation");
            assert_eq!(violation.value, value);
            assert_eq!(
                serde_json::to_string(&violation).expect("serializable"),
                written
            );
        }
    }

    /// The examples of the contract must be exactly what the type reads and writes.
    #[test]
    fn contract_examples_survive_a_round_trip() {
        let contract = include_str!("../../docs/contracts.md");
        // The examples after it are of the baseline file, which the standard provider tests.
        let results = contract
            .split("\n## Baseline file")
            .next()
            .unwrap_or(contract);
        let examples: Vec<&str> = results
            .split("```json\n")
            .skip(1)
            .filter_map(|block| block.split("```").next())
            .collect();
        assert_eq!(examples.len(), 3);

        for example in examples {
            let written: serde_json::Value = serde_json::from_str(example).expect("JSON");
            let result: CheckResult = serde_json::from_str(example).expect("a result");
            assert_eq!(result.schema_version, RESULT_SCHEMA_VERSION);
            assert_eq!(
                serde_json::to_value(&result).expect("serializable"),
                written
            );
        }
    }
}
