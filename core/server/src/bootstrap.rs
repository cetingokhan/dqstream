// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Process start-up: logging, global configuration and pipeline definitions.

use std::collections::HashSet;

use dqstream_common::DqsError;
use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

use crate::config::{AppConfig, CONFIG_VERSION, PipelinesFile, SUPPORTED_SOURCE_KINDS};

/// Prefix of the environment variables that override `config.toml`.
const ENV_PREFIX: &str = "DQSTREAM_";

/// Separator for nested keys, so that `_` stays part of a key name.
const ENV_NESTING_SEPARATOR: &str = "__";

/// Keys that would ask for code to be loaded at run time.
const PLUGIN_KEYS: [&str; 4] = ["plugin", "plugins", "library", "libraries"];

/// Installs the global log subscriber. `RUST_LOG` overrides the `info` default.
pub fn init_logging() {
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
}

/// Loads the global configuration: defaults, then `config.toml`, then the environment.
///
/// # Errors
///
/// Returns [`DqsError::Config`] if a source cannot be parsed or has a wrong type.
pub fn load_config() -> Result<AppConfig, DqsError> {
    let config: AppConfig = Figment::new()
        .merge(Serialized::defaults(AppConfig::default()))
        .merge(Toml::file("config.toml"))
        .merge(Env::prefixed(ENV_PREFIX).split(ENV_NESTING_SEPARATOR))
        .extract()
        .map_err(|e| DqsError::Config(e.to_string()))?;

    info!("Configuration loaded successfully");
    Ok(config)
}

/// Reads and validates the pipeline definitions file.
///
/// # Errors
///
/// Returns [`DqsError::Config`] if the file cannot be read or is invalid.
pub fn load_pipelines(path: &str) -> Result<PipelinesFile, DqsError> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| DqsError::Config(format!("Failed to read pipelines file '{path}': {e}")))?;

    let file = parse_pipelines(&content)?;

    info!(
        count = file.pipelines.len(),
        "Pipelines loaded from '{path}'"
    );
    Ok(file)
}

/// Parses and validates pipeline definitions from YAML text.
fn parse_pipelines(content: &str) -> Result<PipelinesFile, DqsError> {
    reject_runtime_plugins(content)?;

    let file: PipelinesFile = serde_yaml::from_str(content)
        .map_err(|e| DqsError::Config(format!("Failed to parse pipelines YAML: {e}")))?;

    if file.version != CONFIG_VERSION {
        return Err(DqsError::Config(format!(
            "Unsupported pipeline file version {}; this build reads version {CONFIG_VERSION}",
            file.version
        )));
    }

    if file.pipelines.is_empty() {
        return Err(DqsError::Config(
            "pipelines.yaml must define at least one pipeline".to_string(),
        ));
    }

    let mut seen = HashSet::new();
    for pipeline in &file.pipelines {
        let name = &pipeline.name;

        if !seen.insert(name) {
            return Err(DqsError::Config(format!(
                "Duplicate pipeline name: '{name}'"
            )));
        }

        if !SUPPORTED_SOURCE_KINDS.contains(&pipeline.source.kind.as_str()) {
            return Err(DqsError::Config(format!(
                "Pipeline '{name}': unsupported source kind '{}'. Supported: [{}]",
                pipeline.source.kind,
                SUPPORTED_SOURCE_KINDS.join(", ")
            )));
        }

        if pipeline.processing.window_size == 0 {
            return Err(DqsError::Config(format!(
                "Pipeline '{name}': window_size must be greater than 0"
            )));
        }
    }

    Ok(file)
}

/// Fails with an explanation when the file asks to load a plugin.
///
/// The `config` of a check belongs to the check and is not inspected.
fn reject_runtime_plugins(content: &str) -> Result<(), DqsError> {
    fn find(value: &serde_yaml::Value) -> Option<&str> {
        match value {
            serde_yaml::Value::Mapping(map) => {
                map.iter().find_map(|(key, value)| match key.as_str() {
                    Some("config") => None,
                    Some(key) if PLUGIN_KEYS.contains(&key) => Some(key),
                    _ => find(value),
                })
            }
            serde_yaml::Value::Sequence(items) => items.iter().find_map(find),
            _ => None,
        }
    }

    // Syntax errors are reported by the typed parser, which gives the position.
    let Ok(document) = serde_yaml::from_str::<serde_yaml::Value>(content) else {
        return Ok(());
    };
    match find(&document) {
        Some(key) => Err(DqsError::Config(format!(
            "'{key}': DQStream does not load plugins at run time. Compile the provider into \
             the binary; see docs/standards.md, \"Extension model\""
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use figment::Jail;

    use super::{load_config, parse_pipelines};

    fn pipeline(name: &str, source_kind: &str, window_size: usize) -> String {
        format!(
            r#"
  - name: "{name}"
    source: {{ kind: {source_kind}, connection: "c", topic: "t", group_id: "g" }}
    sink: {{ kind: kafka, connection: "c", topic: "r" }}
    processing: {{ window_size: {window_size} }}
    targets: []"#
        )
    }

    fn error_of(entries: &[String]) -> String {
        let yaml = format!("version: 1\npipelines:{}", entries.concat());
        match parse_pipelines(&yaml) {
            Ok(_) => panic!("expected the configuration to be rejected"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn shipped_pipeline_file_is_valid() {
        let file = parse_pipelines(include_str!("../../../pipelines.yaml"));
        assert!(file.is_ok(), "{file:?}");
    }

    #[test]
    fn rejects_a_missing_or_unsupported_version() {
        let entry = pipeline("a", "kafka", 1);
        for (header, expected) in [("", "version"), ("version: 2\n", "version 2")] {
            let yaml = format!("{header}pipelines:{entry}");
            let error = parse_pipelines(&yaml)
                .map(|_| ())
                .map_err(|e| e.to_string());
            assert!(
                matches!(&error, Err(e) if e.contains(expected)),
                "{error:?}"
            );
        }
    }

    #[test]
    fn rejects_duplicate_names() {
        let entries = [pipeline("a", "kafka", 1), pipeline("a", "kafka", 1)];
        assert!(error_of(&entries).contains("Duplicate pipeline name"));
    }

    #[test]
    fn refuses_to_load_plugins_at_run_time() {
        let yaml = format!(
            "version: 1\nplugins: [libcustom.so]\npipelines:{}",
            pipeline("a", "kafka", 1)
        );
        let error = parse_pipelines(&yaml)
            .map(|_| ())
            .map_err(|e| e.to_string());
        assert!(
            matches!(&error, Err(e) if e.contains("does not load plugins")),
            "{error:?}"
        );
    }

    #[test]
    fn rejects_unknown_keys() {
        let yaml = format!(
            "version: 1\nshared_object: x\npipelines:{}",
            pipeline("a", "kafka", 1)
        );
        let error = parse_pipelines(&yaml)
            .map(|_| ())
            .map_err(|e| e.to_string());
        assert!(
            matches!(&error, Err(e) if e.contains("shared_object")),
            "{error:?}"
        );
    }

    #[test]
    fn rejects_unsupported_source_kind() {
        let entries = [pipeline("a", "carrier_pigeon", 1)];
        assert!(error_of(&entries).contains("unsupported source kind"));
    }

    #[test]
    fn rejects_zero_window_size() {
        let entries = [pipeline("a", "kafka", 0)];
        assert!(error_of(&entries).contains("window_size"));
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn environment_overrides_keys_that_contain_underscores() {
        Jail::expect_with(|jail| {
            jail.create_file("config.toml", r#"pipelines_path = "from-file.yaml""#)?;
            jail.set_env("DQSTREAM_PIPELINES_PATH", "from-env.yaml");

            let config = load_config().map_err(|e| e.to_string())?;

            assert_eq!(config.pipelines_path, "from-env.yaml");
            Ok(())
        });
    }
}
