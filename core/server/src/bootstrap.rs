// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Process start-up: logging, global configuration and pipeline definitions.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use dqstream_sdk::Error;
use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

use crate::config::{AppConfig, CONFIG_VERSION, PipelinesFile};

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

/// Loads the global configuration: defaults, then a TOML file, then the environment.
///
/// # Arguments
///
/// * `file` - the file to read, which has to exist; `config.toml`, if there is one, when `None`.
///
/// # Errors
///
/// Returns [`Error::Config`] if the named file is missing, or a source cannot be parsed or has
/// a wrong type.
pub fn load_config(file: Option<&Path>) -> Result<AppConfig, Error> {
    if let Some(file) = file
        && !file.is_file()
    {
        return Err(Error::Config(format!(
            "there is no configuration file '{}'",
            file.display()
        )));
    }
    let config: AppConfig = Figment::new()
        .merge(Serialized::defaults(AppConfig::default()))
        .merge(Toml::file(file.unwrap_or(Path::new("config.toml"))))
        .merge(Env::prefixed(ENV_PREFIX).split(ENV_NESTING_SEPARATOR))
        .extract()
        .map_err(|e| Error::Config(e.to_string()))?;

    info!("Configuration loaded successfully");
    Ok(config)
}

/// Reads and validates the pipeline definitions file.
///
/// # Arguments
///
/// * `path` - the YAML file, relative to the working directory or absolute.
///
/// # Errors
///
/// Returns [`Error::Config`] if the file cannot be read or is invalid.
pub fn load_pipelines(path: &str) -> Result<PipelinesFile, Error> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| Error::Config(format!("Failed to read pipelines file '{path}': {e}")))?;

    let file = parse_pipelines(&content)?;

    info!(
        count = file.pipelines.len(),
        "Pipelines loaded from '{path}'"
    );
    Ok(file)
}

/// Parses and validates pipeline definitions from YAML text.
///
/// # Arguments
///
/// * `content` - the text of a pipeline file.
fn parse_pipelines(content: &str) -> Result<PipelinesFile, Error> {
    reject_runtime_plugins(content)?;

    let file: PipelinesFile = serde_yaml::from_str(content)
        .map_err(|e| Error::Config(format!("Failed to parse pipelines YAML: {e}")))?;

    if file.version != CONFIG_VERSION {
        return Err(Error::Config(format!(
            "Unsupported pipeline file version {}; this build reads version {CONFIG_VERSION}",
            file.version
        )));
    }

    if file.pipelines.is_empty() {
        return Err(Error::Config(
            "pipelines.yaml must define at least one pipeline".to_string(),
        ));
    }

    let mut seen = HashSet::new();
    let mut state_files = HashSet::new();
    for pipeline in &file.pipelines {
        let name = &pipeline.name;

        if !seen.insert(name) {
            return Err(Error::Config(format!("Duplicate pipeline name: '{name}'")));
        }
        // One would overwrite what the other saved.
        if let Some(path) = &pipeline.state_file
            && !state_files.insert(resolved(path))
        {
            return Err(Error::Config(format!(
                "Pipeline '{name}': another pipeline has the state_file '{}' already",
                path.display()
            )));
        }
    }

    Ok(file)
}

/// The file a path names, however it is spelled, as far as the file system can tell. A file that
/// does not exist yet is placed in its folder.
///
/// # Arguments
///
/// * `path` - relative to the working directory or absolute.
fn resolved(path: &Path) -> PathBuf {
    if let Ok(file) = path.canonicalize() {
        return file;
    }
    let folder = path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    match (folder.canonicalize(), path.file_name()) {
        (Ok(folder), Some(name)) => folder.join(name),
        _ => path.to_path_buf(),
    }
}

/// Fails with an explanation when the file asks to load a plugin.
///
/// The `config` of a check belongs to the check and is not inspected.
///
/// # Arguments
///
/// * `content` - the text of a pipeline file.
fn reject_runtime_plugins(content: &str) -> Result<(), Error> {
    /// The first key that asks for a plugin.
    ///
    /// # Arguments
    ///
    /// * `value` - the part of the file to search, with everything below it.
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
        Some(key) => Err(Error::Config(format!(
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
    fn rejects_a_state_file_used_twice_however_it_is_spelled() {
        // Absolute, so that no other test that changes the working directory matters.
        let folder = env!("CARGO_MANIFEST_DIR");
        for other in ["state.json", "./state.json", "src/../state.json"] {
            let entries = [("a", "state.json"), ("b", other)].map(|(name, file)| {
                format!(
                    "{}\n    state_file: '{folder}/{file}'",
                    pipeline(name, "kafka", 1)
                )
            });
            let error = error_of(&entries);
            assert!(
                error.contains("'b'") && error.contains("state_file"),
                "{error}"
            );
        }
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
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn environment_overrides_keys_that_contain_underscores() {
        Jail::expect_with(|jail| {
            jail.create_file("config.toml", r#"pipelines_path = "from-file.yaml""#)?;
            jail.set_env("DQSTREAM_PIPELINES_PATH", "from-env.yaml");

            let config = load_config(None).map_err(|e| e.to_string())?;

            assert_eq!(config.pipelines_path, "from-env.yaml");
            Ok(())
        });
    }
}
