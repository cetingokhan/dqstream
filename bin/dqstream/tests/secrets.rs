// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What a variable held is never in a message about the settings, and never in the log for a
//! password. Needs no Kafka.

use std::{env, fs, path::PathBuf, process::Command};

use dqstream_provider_kafka::KafkaProvider;
use dqstream_provider_standard::StandardProvider;
use dqstream_server::{Engine, config::PipelinesFile};

/// What every variable of these tests holds. The quote shows up escaped in quoted text.
const VALUE: &str = "s3cr3t\"value";

/// The part of [`VALUE`] that no way of writing it changes.
const MARK: &str = "s3cr3t";

/// A pipeline file that reads a file and writes to Kafka, or the other way round.
fn pipelines(connections: &str, source: &str, sink: &str) -> String {
    format!(
        "
version: 1
connections: {connections}
pipelines:
  - name: orders
    source: {source}
    sinks: [{sink}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio, config: {{ max_null_ratio: 0.1 }} }}]
"
    )
}

/// Why the file is refused, when every variable holds [`VALUE`].
fn refusal(yaml: &str) -> String {
    let file: PipelinesFile = yaml_serde::from_str(yaml).expect("YAML");
    Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        .variables(|_| Some(VALUE.to_string()))
        .build()
        .expect("an engine")
        .check(&file)
        .expect_err(yaml)
        .to_string()
}

#[tokio::test]
async fn a_refused_setting_is_shown_as_its_variable() {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let file = format!("{{ kind: file, path: '{manifest}' }}");
    let kafka = "{ kind: kafka, connection: c, topic: t }";
    let secured = |security: &str| {
        format!("{{ kind: kafka, connection: c, topic: t, security: {security} }}")
    };

    let mut cases: Vec<(String, String)> = [
        // The wrong type, and a value that is none of the known ones.
        secured("\"${S}\""),
        secured("{ protocol: \"${S}\" }"),
        secured("{ protocol: sasl_ssl, mechanism: \"${S}\" }"),
        // Files that cannot be read.
        secured("{ protocol: ssl, ca_file: \"${S}\" }"),
        secured("{ protocol: ssl, ca_file: \"/no/such/${S}.pem\" }"),
        secured("{ protocol: ssl, certificate_file: \"${S}\", key_file: \"${S}\" }"),
        "{ kind: file, path: \"/no/such/${S}\" }".to_string(),
    ]
    .into_iter()
    .map(|sink| (file.clone(), sink))
    .collect();
    for source in [
        "{ kind: file, path: \"${S}\" }".to_string(),
        // A position file below a file cannot be read.
        format!("{{ kind: file, path: '{manifest}', position_file: \"{manifest}/${{S}}\" }}"),
    ] {
        cases.push((source, kafka.to_string()));
    }

    for (source, sink) in cases {
        let yaml = pipelines("{}", &source, &sink);
        let message = refusal(&yaml);
        assert!(!message.contains(MARK), "{yaml}\n{message}");
    }
}

#[tokio::test]
async fn a_setting_of_a_connection_is_shown_as_its_variable_too() {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let yaml = pipelines(
        "{ main: { connection: c, security: { protocol: \"${PROTOCOL}\" } } }",
        &format!("{{ kind: file, path: '{manifest}' }}"),
        "{ kind: kafka, connection_ref: main, topic: t }",
    );

    let message = refusal(&yaml);

    assert!(!message.contains(MARK), "{message}");
    assert!(
        message.contains("Pipeline 'orders': sinks[0]") && message.contains("`${PROTOCOL}`"),
        "{message}"
    );
}

/// An empty folder of its own for a test.
fn folder(name: &str) -> PathBuf {
    let path = env::temp_dir().join(format!("dqstream-secrets-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("a temporary folder");
    path
}

/// Everything `dqstream check` prints, with all logging on.
fn check(name: &str, security: &str) -> (bool, String) {
    let directory = folder(name);
    let yaml = pipelines(
        &format!("{{ main: {{ connection: '127.0.0.1:1', security: {security} }} }}"),
        "{ kind: kafka, connection_ref: main, topic: orders, group_id: g }",
        "{ kind: kafka, connection_ref: main, topic: results }",
    );
    fs::write(directory.join("pipelines.yaml"), yaml).expect("the pipeline file");
    let output = Command::new(env!("CARGO_BIN_EXE_dqstream"))
        .arg("check")
        .current_dir(&directory)
        .env_remove("DQSTREAM_PIPELINES_PATH")
        .env("RUST_LOG", "trace")
        .env("SECRET", VALUE)
        .output()
        .expect("the program runs");
    let printed = [output.stdout, output.stderr].concat();
    (
        output.status.success(),
        String::from_utf8_lossy(&printed).into_owned(),
    )
}

#[test]
fn a_password_is_not_logged_even_with_all_logging_on() {
    let (accepted, printed) = check(
        "accepted",
        "{ protocol: sasl_plaintext, mechanism: PLAIN, username: u, password: \"${SECRET}\" }",
    );
    assert!(accepted, "{printed}");
    assert!(printed.contains("KafkaSource created"), "{printed}");
    assert!(!printed.contains(MARK), "{printed}");

    let (accepted, printed) = check("refused", "\"${SECRET}\"");
    assert!(!accepted, "{printed}");
    assert!(printed.contains("${SECRET}"), "{printed}");
    assert!(!printed.contains(MARK), "{printed}");
}
