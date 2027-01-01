// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What the engine refuses to start with, and what the refusal says.

use dqstream_provider_kafka::KafkaProvider;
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
    let file: PipelinesFile = oneyaml::from_str(yaml).expect("YAML");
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

#[test]
fn says_what_is_wrong_with_a_record() {
    let field = "      - field: amount
        extract: { mode: json_root, rule: $.amount }
        checks: [{ kind: null_ratio, config: { max_null_ratio: 0.1 } }]
";
    let record = |fields: &str, checks: &str| {
        let extract = "{ mode: json_root, rule: $.amount }";
        let fields = fields.replace('@', extract);
        format!("      - record: order\n{fields}        checks: [{checks}]\n")
    };
    let rule = "{ kind: rule, config: { expect: amount > 0, max_violation_ratio: 0 } }";
    let one = "        fields: { amount: @ }\n";
    for (target, expected) in [
        (
            record("", rule),
            "'amount' is not a field of the record. Its fields: []",
        ),
        (
            record("        extract: @\n", rule),
            "target 'order' needs either",
        ),
        (
            record("        field: amount\n        extract: @\n", rule),
            "target 'amount' needs either",
        ),
        (
            record(
                "        fields: { amount: { mode: regex, rule: x } }\n",
                rule,
            ),
            "record 'order', field 'amount': only the json_root",
        ),
        (
            record("        fields: { total: @ }\n", rule),
            "record 'order', check 'rule': expect: 'amount > 0', character 1: 'amount' is not",
        ),
        (
            record(one, &rule.replace("amount > 0", "'!(total > 0)'")),
            "record 'order', check 'rule': expect: '!(total > 0)', character 3: 'total' is not",
        ),
        (
            record(&one.replace("amount", &"a".repeat(101)), rule),
            "longer than 100 characters",
        ),
        (
            record(one, "{ kind: null_ratio, config: { max_null_ratio: 0 } }"),
            "unsupported record check kind 'null_ratio'",
        ),
        (
            record(
                one,
                &rule.replace("kind: rule,", "kind: rule, alert_after: 2,"),
            ),
            "record 'order', check 'rule': alert_after needs",
        ),
    ] {
        let message = refusal(field, &target);
        assert!(message.contains(expected), "{message}");
    }
    let message = refusal("kind: null_ratio", "kind: rule");
    assert!(
        message.contains("unsupported check kind 'rule'"),
        "{message}"
    );
}

#[test]
fn says_what_does_not_go_with_several_workers() {
    let several = "name: orders\n    workers: 2";
    let message = refusal("name: orders", several);
    assert!(
        message.contains("Pipeline 'orders': source: several workers cannot share"),
        "{message}"
    );
    let file: PipelinesFile =
        oneyaml::from_str(&valid().replace("name: orders", several)).expect("YAML");
    let checked = Engine::builder()
        .provider(&StandardProvider)
        .build()
        .expect("an engine")
        .check(&file)
        .expect_err("a refusal");
    assert_eq!(checked.to_string(), message, "check says the same as run");

    let message = refusal("name: orders", "name: orders\n    workers: 257");
    assert!(
        message.contains("workers: 257 are more than the 256"),
        "{message}"
    );

    let none = valid().replace("name: orders", "name: orders\n    workers: 0");
    let error = oneyaml::from_str::<PipelinesFile>(&none).expect_err("a refusal");
    assert!(error.to_string().contains("nonzero"), "{error}");
}

#[tokio::test]
async fn several_workers_do_not_count_failing_windows_in_a_row_yet() {
    let yaml = valid()
        .replace("name: orders", "name: orders\n    workers: 2")
        .replace(
            "source: { kind: file, path: '",
            "source: { kind: kafka, connection: '127.0.0.1:1', group_id: g, topic: t } #",
        )
        .replace("kind: null_ratio,", "kind: null_ratio, alert_after: 2,")
        .replace(
            "    processing:",
            "    state_file: state.json\n    processing:",
        );
    let file: PipelinesFile = oneyaml::from_str(&yaml).expect("YAML");
    let engine = Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        .build()
        .expect("an engine");
    let error = engine.check(&file).expect_err("a refusal").to_string();
    assert!(
        error
            .contains("field 'amount', check 'null_ratio': alert_after does not work with several"),
        "{error}"
    );
}
