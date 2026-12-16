// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Global application config — loaded from config.toml + DQSTREAM_* env vars
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct AppConfig {
    /// Path to the pipelines YAML definition file.
    pub pipelines_path: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            pipelines_path: "pipelines.yaml".to_string(),
        }
    }
}

// ---------------------------------------------------------------------------
// Pipeline definitions — loaded from pipelines.yaml
// ---------------------------------------------------------------------------

/// Top-level structure of the pipelines YAML file.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct PipelinesFile {
    /// Version of the file format, see `docs/contracts.md`.
    pub version: u32,
    pub pipelines: Vec<PipelineConfig>,
}

/// A single pipeline: source → processing → targets (field + checks) → sink.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    /// Unique human-readable name for this pipeline.
    pub name: String,
    pub source: SourceConfig,
    pub sink: SinkConfig,
    pub processing: ProcessingConfig,
    /// One or more target fields, each with its own set of quality checks.
    pub targets: Vec<TargetConfig>,
}

/// Which broker to consume from and its connection details.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Source type: `"kafka"`, `"redis_stream"`, `"iggy"`, `"flight"`, `"pubsub"`.
    pub kind: String,
    /// Broker connection string (e.g. "localhost:9092" for Kafka).
    pub connection: String,
    /// Topic, stream key, or Flight endpoint to consume from.
    pub topic: String,
    /// Consumer group identifier (broker-specific).
    pub group_id: String,
}

/// Where to publish check results.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SinkConfig {
    /// Sink type: `"kafka"`, `"redis_stream"`, `"iggy"`, `"flight"`, `"pubsub"`.
    pub kind: String,
    /// Broker connection string.
    pub connection: String,
    /// Output topic, stream key, or Flight endpoint.
    pub topic: String,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ProcessingConfig {
    /// Number of messages to accumulate before running windowed checks
    /// (e.g. PSI, `null_ratio`, outlier). Per-message checks (e.g. schema)
    /// run immediately on every message regardless of this setting.
    pub window_size: usize,
}

/// Supported extraction strategy for target fields.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum ExtractMode {
    JsonRoot,
    Regex,
}

/// Rule used to extract a target field from incoming messages.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ExtractConfig {
    pub mode: ExtractMode,
    pub rule: String,
}

/// A target field and its associated quality checks.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    /// The data field to analyse (e.g. "amount", "price").
    pub field: String,
    /// Extraction rule used to locate the field inside the raw message.
    pub extract: ExtractConfig,
    /// Ordered list of checks to run on this field.
    pub checks: Vec<CheckEntry>,
}

/// An entry in a target's `checks` list.
///
/// `kind` selects the check implementation (e.g. "psi", "schema", "`null_ratio`").
/// `config` carries check-specific parameters as an opaque YAML value that the
/// check factory deserializes into the concrete config struct.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CheckEntry {
    pub kind: String,
    #[serde(default = "default_check_config")]
    pub config: serde_yaml::Value,
}

fn default_check_config() -> serde_yaml::Value {
    serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
}

/// The pipeline file format this build reads.
pub const CONFIG_VERSION: u32 = 1;

/// Source `kind` values that have a concrete [`dqstream_ingestion`] implementation.
pub const SUPPORTED_SOURCE_KINDS: &[&str] = &["kafka"];
