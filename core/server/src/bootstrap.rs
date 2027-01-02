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
use oneyaml::{Compat, DuplicateKeys, Limits, Settings, Value, code};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

use crate::{
    config::{AppConfig, CONFIG_VERSION, PipelinesFile, SourceConfig},
    connections, metrics,
};

/// Prefix of the environment variables that override `config.toml`.
const ENV_PREFIX: &str = "DQSTREAM_";

/// The settings that the environment may override, as `config.toml` names them.
const ENV_KEYS: [&str; 4] = [
    "pipelines_path",
    "health_address",
    "metrics_address",
    "memory_budget_mib",
];

/// Separator for nested keys, so that `_` stays part of a key name.
const ENV_NESTING_SEPARATOR: &str = "__";

/// Keys that would ask for code to be loaded at run time.
const PLUGIN_KEYS: [&str; 4] = ["plugin", "plugins", "library", "libraries"];

/// How the pipeline file is read. Scalars are read as `serde_yaml` read them where the two agree,
/// a key written twice is refused, and size, nesting and alias expansion are bounded.
const YAML_SETTINGS: Settings = Compat::serde_yaml()
    .duplicate_keys(DuplicateKeys::Error)
    .limits(Limits::untrusted());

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
        // Other variables with the prefix are not settings: they may be variables of the
        // pipeline file.
        .merge(
            Env::prefixed(ENV_PREFIX)
                .only(&ENV_KEYS)
                .split(ENV_NESTING_SEPARATOR),
        )
        .extract()
        .map_err(|e| Error::Config(e.to_string()))?;
    if let (Some(health), Some(metrics)) = (config.health_address, config.metrics_address)
        && metrics::clash(health, metrics)
    {
        return Err(Error::Config(format!(
            "metrics_address {metrics} and health_address {health} cannot both be listened on: \
             give them different ports"
        )));
    }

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

/// Reads the settings of a source from a file of their own: what follows `source:` in a pipeline
/// file.
///
/// # Arguments
///
/// * `path` - the YAML file, relative to the working directory or absolute.
///
/// # Errors
///
/// Returns [`Error::Config`] if the file cannot be read or is invalid.
pub(crate) fn load_source(path: &Path) -> Result<SourceConfig, Error> {
    let fail = |e: String| Error::Config(format!("source file '{}': {e}", path.display()));
    let content = std::fs::read_to_string(path).map_err(|e| fail(e.to_string()))?;
    reject_runtime_plugins(&content)?;
    oneyaml::from_str_with(&content, &YAML_SETTINGS).map_err(|e| fail(parse_error(&e).to_string()))
}

/// Parses and validates pipeline definitions from YAML text.
///
/// # Arguments
///
/// * `content` - the text of a pipeline file.
pub(crate) fn parse_pipelines(content: &str) -> Result<PipelinesFile, Error> {
    reject_runtime_plugins(content)?;

    let file: PipelinesFile =
        oneyaml::from_str_with(content, &YAML_SETTINGS).map_err(|e| parse_error(&e))?;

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
        // Else nothing would hold the pipeline back when results cannot be stored.
        if !pipeline.sinks.iter().any(|sink| sink.required) {
            return Err(Error::Config(format!(
                "Pipeline '{name}': at least one of `sinks` has to be required, which is what \
                 a sink is unless it says `required: false`"
            )));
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
    connections::check(&file)?;

    Ok(file)
}

/// Says what is wrong and where, without repeating what the file holds there, which may be a
/// secret. Names of keys and the types that were expected are repeated.
///
/// # Arguments
///
/// * `error` - why the file could not be read.
fn parse_error(error: &oneyaml::Error) -> Error {
    let code = error.code();
    let message = &error.diagnostic().message;
    let summary = code.info().map_or("invalid YAML", |info| info.summary);
    let what = match code {
        // These quote a key and nothing else.
        code::UNKNOWN_FIELD | code::MISSING_FIELD | code::DUPLICATE_FIELD | code::DUPLICATE_KEY => {
            message.clone()
        }
        // These quote the value first; what was expected, at the end, comes from the types.
        code::TYPE_MISMATCH | code::INVALID_VALUE | code::UNKNOWN_VARIANT => {
            message.rsplit_once(", expected ").map_or_else(
                || summary.to_string(),
                |(_, expected)| format!("{summary}, expected {expected}"),
            )
        }
        // Anything else may quote any part of the file.
        _ => summary.to_string(),
    };
    let path = error
        .path()
        .map_or_else(String::new, |path| format!(" at {path}"));
    let location = error.location().map_or_else(String::new, |location| {
        format!(" at line {} column {}", location.line(), location.column())
    });
    Error::Config(format!(
        "Failed to parse pipelines YAML: {what}{path}{location}"
    ))
}

/// The file a path names, however it is spelled, as far as the file system can tell. A file that
/// does not exist yet is placed in its folder.
///
/// # Arguments
///
/// * `path` - relative to the working directory or absolute.
pub(crate) fn resolved(path: &Path) -> PathBuf {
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
/// The `config` of a check belongs to the check and is not inspected; everywhere else a key
/// named `config` is looked into like any other.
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
    fn find(value: &Value) -> Option<&str> {
        // A tag, as in `!name {...}`, hides nothing, neither on a value nor on a key.
        match value.untag_ref() {
            Value::Mapping(map) => {
                map.iter()
                    .find_map(|(key, value)| match key.untag_ref().as_str() {
                        Some(key) if PLUGIN_KEYS.contains(&key) => Some(key),
                        _ => find(value),
                    })
            }
            Value::Sequence(items) => items.iter().find_map(find),
            _ => None,
        }
    }

    // Syntax errors are reported by the typed parser, which gives the position.
    let Ok(mut document) = oneyaml::from_str_with::<Value>(content, &YAML_SETTINGS) else {
        return Ok(());
    };
    let document = document.untag_mut();
    // The names of connections are the user's own, so only what they hold is looked at.
    if let Some(connections) = document.get_mut("connections").map(Value::untag_mut)
        && let Some(named) = connections.as_mapping_mut()
    {
        let held = std::mem::take(named).into_iter().map(|(_, value)| value);
        *connections = Value::Sequence(held.collect());
    }
    // Only what a check holds in its `config` is the check's own.
    let checks = document
        .get_mut("pipelines")
        .map(Value::untag_mut)
        .and_then(Value::as_sequence_mut)
        .into_iter()
        .flatten()
        .filter_map(|pipeline| {
            let targets = pipeline.untag_mut().get_mut("targets")?;
            targets.untag_mut().as_sequence_mut()
        })
        .flatten()
        .filter_map(|target| {
            let checks = target.untag_mut().get_mut("checks")?;
            checks.untag_mut().as_sequence_mut()
        })
        .flatten()
        .filter_map(|check| check.untag_mut().as_mapping_mut());
    for check in checks {
        check.remove(&Value::from("config"));
    }
    match find(document) {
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
    use oneyaml::Value;

    use super::{load_config, parse_pipelines};
    use crate::config::{AppConfig, Publish};

    fn pipeline(name: &str, source_kind: &str, window_size: usize) -> String {
        format!(
            r#"
  - name: "{name}"
    source: {{ kind: {source_kind}, connection: "c", topic: "t", group_id: "g" }}
    sinks: [{{ kind: kafka, connection: "c", topic: "r" }}]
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
    fn needs_a_sink_that_is_required() {
        let entry = pipeline("a", "kafka", 1);
        for (from, to) in [
            (
                "sinks: [{ kind: kafka,",
                "sinks: [{ kind: kafka, required: false,",
            ),
            (
                "sinks: [{ kind: kafka, connection: \"c\", topic: \"r\" }]",
                "sinks: []",
            ),
        ] {
            let error = error_of(&[entry.replace(from, to)]);
            assert!(error.contains("at least one of `sinks`"), "{to}: {error}");
        }
    }

    #[test]
    fn reads_optional_sinks_and_notifiers() {
        let entry = pipeline("a", "kafka", 1).replace(
            "sinks: [{ kind: kafka, connection: \"c\", topic: \"r\" }]",
            "sinks: [{ kind: kafka, connection: \"c\", topic: \"r\" }, \
             { kind: file, path: p, required: false }]\n    notifiers: [{ kind: hook, url: u }]",
        );
        let file = parse_pipelines(&format!("version: 1\npipelines:{entry}")).expect("valid");
        let pipeline = &file.pipelines[0];
        assert_eq!(
            pipeline
                .sinks
                .iter()
                .map(|s| s.required)
                .collect::<Vec<_>>(),
            [true, false]
        );
        // `required` is read by the engine, not handed to the provider.
        assert!(pipeline.sinks[1].settings.get_str("required").is_none());
        assert_eq!(pipeline.notifiers[0].kind, "hook");
    }

    #[test]
    fn reads_a_sink_that_takes_only_failures() {
        let entry = pipeline("a", "kafka", 1).replace(
            "sinks: [{ kind: kafka, connection: \"c\", topic: \"r\" }]",
            "sinks: [{ kind: kafka, connection: \"c\", topic: \"r\" }, \
             { kind: file, path: p, required: false, publish: failed }, \
             { kind: file, path: q, required: false, publish: problems }]",
        );
        let file = parse_pipelines(&format!("version: 1\npipelines:{entry}")).expect("valid");
        let pipeline = &file.pipelines[0];
        assert_eq!(pipeline.sinks[0].publish, Publish::All);
        assert_eq!(pipeline.sinks[1].publish, Publish::Failed);
        assert_eq!(pipeline.sinks[2].publish, Publish::Problems);
        // `publish` is read by the engine, not handed to the provider.
        assert!(pipeline.sinks[1].settings.get_str("publish").is_none());
    }

    #[test]
    fn rejects_an_unknown_publish_value() {
        let entry = pipeline("a", "kafka", 1)
            .replace("topic: \"r\" }]", "topic: \"r\", publish: sometimes }]");
        let error = error_of(&[entry]);
        assert!(error.contains("publish"), "{error}");
    }

    #[test]
    fn names_the_sinks_key_to_whoever_still_writes_sink() {
        let entry = pipeline("a", "kafka", 1).replace("sinks: [", "sink: [");
        let error = error_of(&[entry]);
        assert!(
            error.contains("unknown field `sink`") && error.contains("`sinks`"),
            "{error}"
        );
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
    fn takes_connections_that_are_used_under_any_name() {
        let yaml = format!(
            "version: 1\nconnections: {{ library: {{ connection: c }} }}\npipelines:{}",
            pipeline("a", "kafka", 1).replace(r#"connection: "c""#, "connection_ref: library")
        );
        let file = parse_pipelines(&yaml).map_err(|e| e.to_string());
        assert!(file.is_ok(), "{file:?}");
    }

    #[test]
    fn rejects_connections_that_are_unused_or_declared_twice() {
        for (connections, expected) in [
            ("{ spare: { connection: c } }", "'spare' is not used"),
            ("{ a: {}, a: {} }", "duplicate"),
        ] {
            let yaml = format!(
                "version: 1\nconnections: {connections}\npipelines:{}",
                pipeline("a", "kafka", 1)
            );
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
    fn refuses_to_load_plugins_at_run_time() {
        for header in [
            "plugins: [libcustom.so]",
            "connections: { main: { library: libcustom.so } }",
            "connections: { main: !t { library: libcustom.so } }",
            "connections: !t { main: { library: libcustom.so } }",
            "!t plugins: [libcustom.so]",
        ] {
            let yaml = format!(
                "version: 1\n{header}\npipelines:{}",
                pipeline("a", "kafka", 1)
            );
            refused_as_plugin(&yaml);
        }
        for (from, to) in [
            ("source: {", "source: { !t plugin: x, "),
            ("source: {", "source: !t { plugin: x, "),
            ("sinks: [{", "sinks: [!t { plugin: x, "),
            (
                "processing:",
                "notifiers: [!t { plugin: x }]\n    processing:",
            ),
            (
                "processing:",
                "notifiers: [{ library: libcustom.so }]\n    processing:",
            ),
        ] {
            let entry = pipeline("a", "kafka", 1).replace(from, to);
            refused_as_plugin(&format!("version: 1\npipelines:{entry}"));
        }
        // Only a check's own `config` is left alone.
        let entry = pipeline("a", "kafka", 1)
            .replace("sinks: [{", "sinks: [{ config: { library: libcustom.so }, ");
        refused_as_plugin(&format!("version: 1\npipelines:{entry}"));
    }

    fn refusal(yaml: &str) -> String {
        match parse_pipelines(yaml) {
            Ok(_) => panic!("expected the file to be refused"),
            Err(error) => error.to_string(),
        }
    }

    fn refused_as_plugin(yaml: &str) {
        let error = parse_pipelines(yaml).map(|_| ()).map_err(|e| e.to_string());
        assert!(
            matches!(&error, Err(e) if e.contains("does not load plugins")),
            "{yaml}: {error:?}"
        );
    }

    #[test]
    fn a_mistyped_reference_is_reported_before_what_it_leaves_unused() {
        let yaml = format!(
            "version: 1\nconnections: {{ main: {{ connection: c }} }}\npipelines:{}",
            pipeline("a", "kafka", 1).replace(r#"connection: "c""#, "connection_ref: mian")
        );
        let error = parse_pipelines(&yaml)
            .map(|_| ())
            .map_err(|e| e.to_string());
        assert!(
            matches!(&error, Err(e) if e.contains("Pipeline 'a': source: there is no connection 'mian'")),
            "{error:?}"
        );
    }

    #[test]
    fn refuses_a_key_written_twice() {
        let entry = pipeline("a", "kafka", 1);
        let twice = [
            format!("version: 1\nversion: 1\npipelines:{entry}"),
            format!(
                "version: 1\npipelines:{}",
                entry.replace("topic: \"t\"", "topic: \"t\", topic: \"u\"")
            ),
        ];
        for yaml in twice {
            let error = refusal(&yaml);
            assert!(error.contains("duplicate"), "{error}");
        }
    }

    #[test]
    fn does_not_repeat_a_wrong_value_and_says_where_it_is() {
        const VALUE: &str = "FAKE_SECRET";
        let entry = pipeline("a", "kafka", 1);
        for (yaml, expected) in [
            (
                format!("version: {VALUE}\npipelines:{entry}"),
                "expected u32 at version at line 1 column 10",
            ),
            (
                format!(
                    "version: 1\npipelines:{}",
                    entry.replace("window_size: 1", &format!("window_size: {VALUE}"))
                ),
                "expected u64 at pipelines[0].processing.window_size",
            ),
            (
                format!(
                    "version: 1\npipelines:{}",
                    entry.replace(
                        "topic: \"r\" }]",
                        &format!("topic: \"r\", publish: {VALUE} }}]")
                    )
                ),
                "expected one of `all`, `failed`, `problems`",
            ),
            (format!("version: 1\npipelines: *{VALUE}\n"), "line 2"),
        ] {
            let error = refusal(&yaml);
            assert!(!error.contains(VALUE), "{error}");
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn bounds_the_size_and_the_nesting_of_the_file() {
        const MIB: usize = 1024 * 1024;
        let entry = pipeline("a", "kafka", 1);
        let file = |topic: &str| {
            let entry = entry.replace("topic: \"t\"", &format!("topic: {topic}"));
            format!("version: 1\npipelines:{entry}")
        };
        assert!(parse_pipelines(&file(&"x".repeat(MIB))).is_ok());
        for (yaml, expected) in [
            (file(&"x".repeat(MIB + 1)), "scalar"),
            (
                format!("{}{}", file("t"), "\n# comment".repeat(2 * MIB)),
                "document",
            ),
            (
                file(&format!("{}{}", "[".repeat(200), "]".repeat(200))),
                "nest",
            ),
        ] {
            let error = refusal(&yaml);
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn accepts_a_byte_order_mark() {
        let yaml = format!(
            "\u{feff}version: 1\npipelines:{}",
            pipeline("a", "kafka", 1)
        );
        let file = parse_pipelines(&yaml).map_err(|e| e.to_string());
        assert!(file.is_ok(), "{file:?}");
    }

    #[test]
    fn reads_a_leading_zero_as_a_number_except_where_text_is_expected() {
        let entry = pipeline("007", "kafka", 1)
            .replace("name: \"007\"", "name: 007")
            .replace("group_id: \"g\"", "group_id: 007, quoted: \"007\"")
            .replace("window_size: 1", "window_size: 010");
        let file = parse_pipelines(&format!("version: 1\npipelines:{entry}")).expect("valid");
        let pipeline = &file.pipelines[0];
        assert_eq!(pipeline.name, "007");
        assert_eq!(pipeline.processing.window_size, Some(10));
        let settings = &pipeline.source.settings;
        assert_eq!(settings.get_str("group_id"), Some(&Value::from(7)));
        assert_eq!(settings.get_str("quoted"), Some(&Value::from("007")));
    }

    #[test]
    fn refuses_a_tag_where_the_file_has_a_fixed_shape() {
        let entry = pipeline("a", "kafka", 1);
        for (from, to) in [
            ("source: {", "source: !t {"),
            ("processing: {", "processing: !t {"),
        ] {
            let yaml = format!("version: 1\npipelines:{}", entry.replace(from, to));
            let error = refusal(&yaml);
            assert!(error.contains("expected"), "{to}: {error}");
        }
    }

    #[test]
    fn takes_a_connection_with_a_tag() {
        let yaml = format!(
            "version: 1\nconnections: {{ main: !t {{ connection: c }} }}\npipelines:{}",
            pipeline("a", "kafka", 1).replace(r#"connection: "c""#, "connection_ref: main")
        );
        let file = parse_pipelines(&yaml).map_err(|e| e.to_string());
        assert!(file.is_ok(), "{file:?}");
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
    fn the_environment_may_set_every_setting() {
        let value = serde_json::to_value(AppConfig::default()).expect("a value");
        let mut keys: Vec<_> = value.as_object().expect("an object").keys().collect();
        keys.sort();
        let mut allowed: Vec<_> = super::ENV_KEYS.iter().collect();
        allowed.sort();
        assert_eq!(keys, allowed);
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn refuses_a_setting_that_is_not_known_and_names_it() {
        Jail::expect_with(|jail| {
            jail.create_file("config.toml", r#"health_adress = "127.0.0.1:9000""#)?;
            // A variable with the prefix is not a setting, so it is let be.
            jail.set_env("DQSTREAM_KAFKA_PASSWORD", "secret");

            let error = load_config(None).expect_err("a refusal").to_string();

            assert!(error.contains("health_adress"), "{error}");
            Ok(())
        });
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn leaves_variables_with_the_prefix_that_are_not_settings() {
        Jail::expect_with(|jail| {
            jail.create_file("config.toml", r#"pipelines_path = "a.yaml""#)?;
            jail.set_env("DQSTREAM_KAFKA_PASSWORD", "secret");

            let config = load_config(None).map_err(|e| e.to_string())?;

            assert_eq!(config.pipelines_path, "a.yaml");
            Ok(())
        });
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn the_metrics_address_is_read_from_the_file_and_the_environment() {
        Jail::expect_with(|jail| {
            assert_eq!(
                load_config(None)
                    .map_err(|e| e.to_string())?
                    .metrics_address,
                None
            );

            jail.create_file("config.toml", r#"metrics_address = "127.0.0.1:9100""#)?;
            let config = load_config(None).map_err(|e| e.to_string())?;
            assert_eq!(config.metrics_address, "127.0.0.1:9100".parse().ok());

            jail.set_env("DQSTREAM_METRICS_ADDRESS", "127.0.0.1:9200");
            let config = load_config(None).map_err(|e| e.to_string())?;
            assert_eq!(config.metrics_address, "127.0.0.1:9200".parse().ok());
            Ok(())
        });
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure signature is fixed by figment::Jail"
    )]
    fn refuses_metrics_on_the_address_of_the_health_probes() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "config.toml",
                "health_address = \"0.0.0.0:9000\"\nmetrics_address = \"127.0.0.1:9000\"\n",
            )?;
            let error = load_config(None).expect_err("a refusal").to_string();
            assert!(
                error.contains("metrics_address") && error.contains("health_address"),
                "{error}"
            );

            // The system picks a port for each.
            jail.create_file(
                "config.toml",
                "health_address = \"127.0.0.1:0\"\nmetrics_address = \"127.0.0.1:0\"\n",
            )?;
            assert!(load_config(None).is_ok());
            Ok(())
        });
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
