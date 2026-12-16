// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The result message, version 1 of the contract in `docs/contracts.md`.

use serde::{Deserialize, Serialize};

/// Value of `schema_version` in every result this SDK builds.
pub const RESULT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Passed,
    Failed,
    /// The check could not decide.
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CloseReason {
    Count,
    Duration,
    Idle,
}

/// The records a result covers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Window {
    pub stream: String,
    pub lane: u32,
    #[serde(with = "position")]
    pub first_position: u128,
    #[serde(with = "position")]
    pub last_position: u128,
    pub record_count: u64,
    /// RFC 3339, UTC.
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub close_reason: CloseReason,
}

/// Which configured check produced a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckId {
    /// Unique per target.
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Records {
    pub evaluated: u64,
    pub malformed: u64,
}

/// The outcome of one check on one field over one window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckResult {
    pub schema_version: u32,
    pub id: String,
    pub pipeline: String,
    pub window: Window,
    pub target: String,
    pub check: CheckId,
    pub status: Status,
    pub severity: Severity,
    pub observed: Option<f64>,
    pub threshold: Option<f64>,
    pub records: Records,
    pub message: String,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// Positions are decimal strings, because JSON numbers cannot hold every value exactly.
mod position {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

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
