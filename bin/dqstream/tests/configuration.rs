// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What the engine refuses to start with, and what the refusal says.

use dqstream_provider_standard::StandardProvider;
use dqstream_server::{Engine, config::PipelinesFile};
use tokio_util::sync::CancellationToken;

/// A pipeline file that would start; each test breaks one part of it.
fn valid() -> String {
    let directory = std::env::temp_dir();
    let output = directory.join(format!("dqstream-config-{}", std::process::id()));
    format!(
        "
version: 1
pipelines:
  - name: orders
    source: {{ kind: file, path: '{input}' }}
    sinks: [{{ kind: file, path: '{output}' }}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio, config: {{ max_null_ratio: 0.1 }} }}]
",
        input = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"),
        output = output.display(),
    )
}

fn refusal(from: &str, to: &str) -> String {
    let yaml = valid();
    assert!(yaml.contains(from), "{from}");
    start(&yaml.replace(from, to))
}

/// Why the engine does not start with this file.
fn start(yaml: &str) -> String {
    let file: PipelinesFile = yaml_serde::from_str(yaml).expect("YAML");
    let engine = Engine::builder()
        .provider(&StandardProvider)
        .build()
        .expect("an engine");
    engine
        .start(&file, &CancellationToken::new())
        .map(|_| ())
        .expect_err("a refusal")
        .to_string()
}

#[test]
fn says_which_pipeline_and_part_is_wrong() {
    let checks = "[{ kind: null_ratio, config: { max_null_ratio: 0.1 } }]";
    let cases = [
        (checks, "[]", "field 'amount' has no checks"),
        (
            "sinks: [{ kind: file",
            "sinks: [{ kind: nowhere",
            "sinks[0]",
        ),
        (
            "sinks: [{ kind: file",
            "sinks: [{ kind: nowhere, required: false }, { kind: file",
            "sinks[0] (nowhere)",
        ),
        (
            "sinks: [{ kind: file",
            "sinks: [{ required: false, kind: file",
            "at least one has to be required",
        ),
        (
            "    processing:",
            "    notifiers: [{ kind: nowhere }]\n    processing:",
            "notifiers[0] (nowhere)",
        ),
        ("source: { kind: file", "source: { kind: nowhere", "source"),
        ("$.amount", "amount", "field 'amount'"),
        ("kind: null_ratio", "kind: magic", "check 'magic'"),
        (
            "max_null_ratio: 0.1",
            "max_null_ratio: 7",
            "check 'null_ratio'",
        ),
        ("window_size: 10", "window_size: 0", "window_size"),
        ("window_size: 10", "idle_timeout: 30s", "needs window_size"),
        (
            "window_size: 10",
            "window_duration: 5m",
            "window_duration needs window_size",
        ),
        (
            "window_size: 10",
            "window_duration: soon",
            "window_duration",
        ),
        (
            "window_size: 10",
            "window_size: 10, idle_timeout: 5",
            "idle_timeout",
        ),
    ];
    for (from, to, expected) in cases {
        let message = refusal(from, to);
        assert!(message.contains("Pipeline 'orders'"), "{message}");
        assert!(message.contains(expected), "{to}: {message}");
    }
}

#[test]
fn refuses_a_pipeline_without_targets() {
    let yaml = valid();
    let without = &yaml[..yaml.find("    targets:").expect("targets")];
    let message = start(&format!("{without}    targets: []\n"));
    assert!(message.contains("Pipeline 'orders': targets"), "{message}");
}
