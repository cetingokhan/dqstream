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

/// The outcome of one check on one field over one window.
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
    use super::{CheckResult, RESULT_SCHEMA_VERSION};

    /// The examples of the contract must be exactly what the type reads and writes.
    #[test]
    fn contract_examples_survive_a_round_trip() {
        let contract = include_str!("../../docs/contracts.md");
        let examples: Vec<&str> = contract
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
