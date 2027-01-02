// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::PathBuf,
};

use dqstream_processor::ViolationSettings;
use dqstream_sdk::{Error, Status};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Global application config — loaded from config.toml + DQSTREAM_* env vars
// ---------------------------------------------------------------------------

/// Settings of the process, from `config.toml` and the environment.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    /// Path to the pipelines YAML definition file.
    pub pipelines_path: String,
    /// Where to answer health probes, such as `0.0.0.0:9000`; nowhere if not set.
    pub health_address: Option<SocketAddr>,
    /// Where to serve metrics in the Prometheus text format, such as `0.0.0.0:9464`. Nothing is
    /// served and nothing is counted if not set.
    pub metrics_address: Option<SocketAddr>,
    /// Memory in MiB that the settings of the pipelines have to fit in by estimate, or DQStream
    /// does not start. Nothing is estimated if not set, and nothing is limited either way.
    pub memory_budget_mib: Option<NonZeroU64>,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            pipelines_path: "pipelines.yaml".to_string(),
            health_address: None,
            metrics_address: None,
            memory_budget_mib: None,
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
    /// Settings declared once, by name: a source, sink or notifier that names one with `connection_ref`
    /// gets them as its own. Each is a map of settings, which its provider validates there.
    #[serde(default)]
    pub connections: oneyaml::Mapping,
    /// The pipelines to run.
    pub pipelines: Vec<PipelineConfig>,
}

/// A single pipeline: source → processing → targets (field or record + checks) → sinks and notifiers.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    /// Unique human-readable name for this pipeline.
    pub name: String,
    /// How many tasks read the source at the same time and check what they read. The source has to
    /// allow it, and more of them than it has partitions do nothing.
    #[serde(default = "one_worker")]
    pub workers: NonZeroUsize,
    /// Where records come from.
    pub source: SourceConfig,
    /// Where results go. At least one must be required, which is the default.
    pub sinks: Vec<SinkConfig>,
    /// Who is told about alerts. Optional: a notifier never holds the pipeline back.
    #[serde(default)]
    pub notifiers: Vec<NotifierConfig>,
    /// When windows close.
    pub processing: ProcessingConfig,
    /// One or more target fields, each with its own set of quality checks.
    pub targets: Vec<TargetConfig>,
    /// Where to keep what has to survive a restart. Needed, and only used, if a check sets
    /// `alert_after`. Each pipeline needs a file of its own.
    #[serde(default)]
    pub state_file: Option<PathBuf>,
}

/// The number of workers of a pipeline that does not say it.
fn one_worker() -> NonZeroUsize {
    NonZeroUsize::MIN
}

/// Which source to read, and its settings.
///
/// The settings belong to the provider of `kind`, which validates them.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SourceConfig {
    /// Source type offered by a provider, for example `"kafka"`.
    pub kind: String,
    /// The other keys of `source`.
    #[serde(flatten)]
    pub settings: oneyaml::Mapping,
}

/// Where to publish check results.
///
/// Like a source, the settings belong to the provider of `kind`.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SinkConfig {
    /// Sink type offered by a provider, for example `"kafka"`.
    pub kind: String,
    /// Whether the pipeline waits for this sink. A required sink that fails pauses reading until
    /// it works again; an optional one is fed from a bounded queue, and what it cannot take is
    /// dropped and logged.
    #[serde(default = "required_by_default")]
    pub required: bool,
    /// Which results it is given. Like `required`, it is read by the engine, not by the provider.
    #[serde(default)]
    pub publish: Publish,
    /// The other keys of the sink.
    #[serde(flatten)]
    pub settings: oneyaml::Mapping,
}

/// A sink is required unless the file says otherwise.
const fn required_by_default() -> bool {
    true
}

/// Which results a sink is given.
#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Publish {
    /// Every result.
    #[default]
    All,
    /// Only the results of checks that failed.
    Failed,
    /// The results of checks that failed or could not decide.
    Problems,
}

impl Publish {
    /// Whether a result with `status` is one of those it asked for.
    ///
    /// It looks at the status, not at `alert.firing`: a failed window that does not alert yet,
    /// because of `alert_after`, still counts as failed.
    ///
    /// # Arguments
    ///
    /// * `status` - the status of one result.
    #[must_use]
    pub const fn includes(self, status: Status) -> bool {
        match self {
            Self::All => true,
            Self::Failed => matches!(status, Status::Failed),
            Self::Problems => matches!(status, Status::Failed | Status::Error),
        }
    }
}

/// Who is told about alerts: the results of checks that fire, and nothing else.
///
/// Like a source, the settings belong to the provider of `kind`.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct NotifierConfig {
    /// Notifier type offered by a provider.
    pub kind: String,
    /// The other keys of the notifier.
    #[serde(flatten)]
    pub settings: oneyaml::Mapping,
}

/// When a window closes. `window_size` must be set; the other keys close a window earlier.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ProcessingConfig {
    /// Close a window after this many records; each partition counts its own. Required, but
    /// optional here so that leaving it out is refused with the reason.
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
    /// A path from the root of a JSON record.
    JsonRoot,
    /// A regular expression; not implemented.
    Regex,
}

/// Rule used to extract a target field from incoming messages.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ExtractConfig {
    /// How the field is located.
    pub mode: ExtractMode,
    /// The rule of that mode, such as `$.payload.amount`.
    pub rule: String,
}

/// What a list of checks looks at: one field, with `field` and `extract`, or a record as a
/// whole, with `record` and, for the checks that need them, `fields`.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    /// The data field to analyse (e.g. "amount", "price").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Extraction rule used to locate the field inside the raw message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extract: Option<ExtractConfig>,
    /// A name of the user's choice for the fields that are looked at together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<String>,
    /// Those fields, by the name the checks know them by. Not needed by a check that only asks
    /// whether a record can be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<BTreeMap<String, ExtractConfig>>,
    /// Ordered list of checks to run on this field or record.
    pub checks: Vec<CheckEntry>,
}

/// What a target looks at, see [`TargetConfig::reads`].
#[derive(Debug, Clone, Copy)]
pub enum Reads<'a> {
    /// One field: its name and where it is.
    Field(&'a str, &'a ExtractConfig),
    /// A record as a whole: its name, and those of its fields that are looked at, if any.
    Record(&'a str, Option<&'a BTreeMap<String, ExtractConfig>>),
}

impl TargetConfig {
    /// The field or record as messages call it.
    pub(crate) fn place(&self) -> String {
        match (&self.field, &self.record) {
            (None, Some(record)) => format!("record '{record}'"),
            (field, _) => format!("field '{}'", field.as_deref().unwrap_or_default()),
        }
    }

    /// What the target looks at.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] unless it has either `field` and `extract`, or `record`, with
    /// or without `fields`.
    pub fn reads(&self) -> Result<Reads<'_>, Error> {
        match (&self.field, &self.extract, &self.record, &self.fields) {
            (Some(field), Some(extract), None, None) => Ok(Reads::Field(field, extract)),
            (None, None, Some(record), fields) => Ok(Reads::Record(record, fields.as_ref())),
            (Some(name), ..) | (None, _, Some(name), _) => Err(Error::Config(format!(
                "target '{name}' needs either field and extract, or record, with or without fields"
            ))),
            _ => Err(Error::Config(
                "a target needs either field and extract, or record, with or without fields".into(),
            )),
        }
    }
}

/// An entry in a target's `checks` list.
///
/// `kind` selects a check offered by a provider, for example `null_ratio`.
/// `config` holds that check's own settings, which the check validates.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CheckEntry {
    /// The check, as registered by its provider.
    pub kind: String,
    /// Unique per field or record; defaults to `kind`.
    #[serde(default)]
    pub name: Option<String>,
    /// The settings of the check.
    #[serde(default = "default_check_config")]
    pub config: oneyaml::Value,
    /// What the results say about the records that break the rule. It is read by the engine,
    /// not by the check.
    #[serde(default)]
    pub violations: ViolationSettings,
    /// Failing windows in a row, within a partition, after which the results say that the check
    /// alerts. Also read by the engine, not by the check.
    #[serde(default)]
    pub alert_after: Option<NonZeroU32>,
}

/// A check without `config` has no settings.
fn default_check_config() -> oneyaml::Value {
    oneyaml::Value::Mapping(oneyaml::Mapping::new())
}

/// The pipeline file format this build reads.
pub const CONFIG_VERSION: u32 = 1;
