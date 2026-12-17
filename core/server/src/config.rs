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

/// Which source to read, and its settings.
///
/// The settings belong to the provider of `kind`, which validates them.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SourceConfig {
    /// Source type offered by a provider, for example `"kafka"`.
    pub kind: String,
    #[serde(flatten)]
    pub settings: serde_yaml::Mapping,
}

/// Where to publish check results.
///
/// Like a source, the settings belong to the provider of `kind`.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SinkConfig {
    /// Sink type offered by a provider, for example `"kafka"`.
    pub kind: String,
    #[serde(flatten)]
    pub settings: serde_yaml::Mapping,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ProcessingConfig {
    /// Close a window after this many records; each partition counts its own.
    #[serde(default)]
    pub window_size: Option<u64>,
    /// Close a window when its records span this long by their timestamps, for example `5m`.
    #[serde(default)]
    pub window_duration: Option<String>,
    /// Close a window when no record arrived for this long, for example `30s`.
    #[serde(default)]
    pub idle_timeout: Option<String>,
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
/// `kind` selects a check offered by a provider, for example `null_ratio`.
/// `config` holds that check's own settings, which the check validates.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CheckEntry {
    pub kind: String,
    /// Unique per field; defaults to `kind`.
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default = "default_check_config")]
    pub config: serde_yaml::Value,
}

fn default_check_config() -> serde_yaml::Value {
    serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
}

/// The pipeline file format this build reads.
pub const CONFIG_VERSION: u32 = 1;
