// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A whole pipeline with no external system: a file in, a file out, and a restart in between.

use std::{fmt::Write as _, fs, path::Path, time::Duration};

use dqstream_provider_standard::StandardProvider;
use dqstream_server::{Engine, config::PipelinesFile};
use tokio_util::sync::CancellationToken;

/// Runs the pipeline until `count` results are in the output file, and returns them.
/// `violations` is the setting of that name of the check, as YAML.
async fn run(directory: &Path, count: usize, violations: &str) -> Vec<serde_json::Value> {
    let target = format!(
        "{{ field: amount, extract: {{ mode: json_root, rule: $.amount }}, checks: [{{ \
         kind: null_ratio, violations: {violations}, config: {{ max_null_ratio: 0.1 }} }}] }}"
    );
    run_target(directory, count, &target).await
}

/// As [`run`], with `target` as the only target, as YAML.
async fn run_target(directory: &Path, count: usize, target: &str) -> Vec<serde_json::Value> {
    let path = |name: &str| directory.join(name).display().to_string();
    let file: PipelinesFile = oneyaml::from_str(&format!(
        r"
version: 1
pipelines:
  - name: files
    source: {{ kind: file, path: '{input}', position_file: '{position}' }}
    sinks: [{{ kind: file, path: '{output}' }}]
    processing: {{ window_size: 10 }}
    targets: [{target}]
",
        input = path("in.ndjson"),
        position = path("position"),
        output = path("out.ndjson"),
    ))
    .expect("a pipeline file");

    let engine = Engine::builder()
        .provider(&StandardProvider)
        .build()
        .expect("an engine");
    let cancel = CancellationToken::new();
    let running = engine.start(&file, &cancel).expect("the pipeline starts");

    let results = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let text = fs::read_to_string(directory.join("out.ndjson")).unwrap_or_default();
            let complete = text.ends_with('\n').then(|| text.lines().count());
            if complete.is_some_and(|lines| lines >= count) {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the results are written");

    cancel.cancel();
    for (name, handle) in running {
        assert!(handle.await.expect("no panic").is_ok(), "{name}");
    }
    results
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON"))
        .collect()
}

fn append(directory: &Path, numbers: std::ops::Range<u32>) {
    let mut lines = fs::read_to_string(directory.join("in.ndjson")).unwrap_or_default();
    for number in numbers {
        let amount = if number % 5 == 0 { "null" } else { "1" };
        writeln!(lines, "{{\"amount\":{amount}}}").expect("a line");
    }
    fs::write(directory.join("in.ndjson"), lines).expect("written");
}

#[tokio::test]
async fn checks_a_file_and_continues_after_a_restart() {
    let directory = std::env::temp_dir().join(format!("dqstream-files-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    let windows = |results: &[serde_json::Value]| -> Vec<(String, f64)> {
        results
            .iter()
            .map(|result| {
                (
                    result["window"]["first_position"]
                        .as_str()
                        .expect("a position")
                        .to_string(),
                    result["observed"].as_f64().expect("a ratio"),
                )
            })
            .collect()
    };

    append(&directory, 0..25);
    let first = run(&directory, 2, "{}").await;
    assert_eq!(windows(&first), [("0".into(), 0.2), ("10".into(), 0.2)]);

    append(&directory, 25..30);
    let all = run(&directory, 3, "{}").await;
    assert_eq!(
        windows(&all),
        [("0".into(), 0.2), ("10".into(), 0.2), ("20".into(), 0.2)]
    );
    // Unless the file asks for more, the records that broke the rule are only counted.
    assert_eq!(
        all[2]["violations"],
        serde_json::json!({ "count": 2, "records": [] })
    );

    fs::remove_dir_all(&directory).expect("cleanup");
}

#[tokio::test]
async fn lists_as_many_records_and_values_as_the_file_asks_for() {
    let directory =
        std::env::temp_dir().join(format!("dqstream-violations-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");

    append(&directory, 0..10);
    let positions = run(&directory, 1, "{ max_records: 5 }").await;
    assert_eq!(
        positions[0]["violations"],
        serde_json::json!({ "count": 2, "records": [{ "position": "0" }, { "position": "5" }] })
    );

    append(&directory, 10..20);
    let all = run(&directory, 2, "{ max_records: 1, include_values: true }").await;
    assert_eq!(
        all[1]["violations"],
        serde_json::json!({ "count": 2, "records": [{ "position": "10", "value": null }] })
    );

    fs::remove_dir_all(&directory).expect("cleanup");
}

#[tokio::test]
async fn judges_unreadable_records_with_no_other_target_and_when_none_can_be_read() {
    let directory =
        std::env::temp_dir().join(format!("dqstream-unreadable-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    let windows = ["{}\n".repeat(9), "{\n".into(), "{\n".repeat(10)].concat();
    fs::write(directory.join("in.ndjson"), windows).expect("written");

    let target = "{ record: readable, checks: [{ kind: unreadable_ratio, \
                  config: { max_unreadable_ratio: 0.1 } }] }";
    let results = run_target(&directory, 2, target).await;
    let found: Vec<_> = results
        .iter()
        .map(|result| {
            let part = |name: &str| result[name].clone();
            (part("target"), part("status"), part("observed"))
        })
        .collect();
    assert_eq!(
        found,
        [
            ("readable".into(), "passed".into(), 0.1.into()),
            ("readable".into(), "failed".into(), 1.0.into()),
        ]
    );

    fs::remove_dir_all(&directory).expect("cleanup");
}

/// A producer renames a field in the middle of a window.
#[tokio::test]
async fn reports_a_renamed_field_and_a_value_of_another_type() {
    let directory = std::env::temp_dir().join(format!("dqstream-shapes-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    let order = |name: &str, amount: &str| {
        format!("{{\"payload\":{{\"id\":1,\"{name}\":{amount},\"note\":null}}}}\n")
    };
    let records = [
        order("amount", "5.5").repeat(10),
        order("amount", "\"5.5\"").repeat(4),
        order("total_amount", "5.5").repeat(5),
        "{\"payload\":null}\n".into(),
    ];
    fs::write(directory.join("in.ndjson"), records.concat()).expect("written");

    let targets = "{ field: amount, extract: { mode: json_root, rule: $.payload.amount }, checks: [{ \
                   kind: value_type, config: { expected: [number], max_violation_ratio: 0.5 } }] }, \
                   { record: order, checks: [{ kind: schema_drift, violations: { max_records: 1 }, \
                   config: { object: $.payload, required: [id, amount], optional: [note], \
                   max_violation_ratio: 0, max_names: 5 } }] }";
    let results = run_target(&directory, 4, targets).await;
    let found: Vec<_> = results
        .iter()
        .map(|result| (result["status"].as_str(), result["observed"].as_f64()))
        .collect();
    assert_eq!(
        found,
        [
            (Some("passed"), Some(0.0)),
            (Some("passed"), Some(0.0)),
            // All four that have the field at all.
            (Some("failed"), Some(1.0)),
            (Some("failed"), Some(0.6)),
        ]
    );
    let details = &results[3]["details"];
    assert_eq!(details["object_absent"], 1);
    assert_eq!(details["missing"], serde_json::json!({ "amount": 5 }));
    assert_eq!(
        details["unexpected"],
        serde_json::json!({ "total_amount": 5 })
    );
    assert_eq!(
        results[3]["violations"],
        serde_json::json!({ "count": 6, "records": [{ "position": "14" }] })
    );

    fs::remove_dir_all(&directory).expect("cleanup");
}

#[tokio::test]
async fn writes_every_result_to_each_sink() {
    let directory = std::env::temp_dir().join(format!("dqstream-sinks-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    append(&directory, 0..10);
    let path = |name: &str| directory.join(name).display().to_string();
    let file: PipelinesFile = oneyaml::from_str(&format!(
        r"
version: 1
pipelines:
  - name: files
    source: {{ kind: file, path: '{input}' }}
    sinks:
      - {{ kind: file, path: '{required}' }}
      - {{ kind: file, path: '{optional}', required: false }}
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio, config: {{ max_null_ratio: 0.1 }} }}]
",
        input = path("in.ndjson"),
        required = path("required.ndjson"),
        optional = path("optional.ndjson"),
    ))
    .expect("a pipeline file");
    let engine = Engine::builder()
        .provider(&StandardProvider)
        .build()
        .expect("an engine");
    let cancel = CancellationToken::new();
    let running = engine.start(&file, &cancel).expect("the pipeline starts");

    let read = |name: &str| fs::read_to_string(directory.join(name)).unwrap_or_default();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !(read("required.ndjson").ends_with('\n') && read("optional.ndjson").ends_with('\n'))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both sinks get the result");
    cancel.cancel();
    for (name, handle) in running {
        assert!(handle.await.expect("no panic").is_ok(), "{name}");
    }

    assert_eq!(read("required.ndjson"), read("optional.ndjson"));
    fs::remove_dir_all(&directory).expect("cleanup");
}

#[tokio::test]
async fn psi_drift_reports_a_shifted_window_the_same_way_on_every_reading() {
    let directory = std::env::temp_dir().join(format!("dqstream-psi-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    let path = |name: &str| directory.join(name).display().to_string();
    let baseline = serde_json::json!({
        "schema_version": 1,
        "kind": "dqstream.baseline",
        "fields": { "amount": { "type": "numeric", "edges": [50], "counts": [500, 500] } },
    });
    fs::write(directory.join("baseline.json"), baseline.to_string()).expect("written");
    // A window as the baseline has it, then one whose values all moved above 50.
    let mut lines = String::new();
    for number in 0..200 {
        let amount = if number < 100 {
            number
        } else {
            60 + number % 40
        };
        writeln!(lines, "{{\"amount\":{amount}}}").expect("a line");
    }
    fs::write(directory.join("in.ndjson"), lines).expect("written");
    let file: PipelinesFile = oneyaml::from_str(&format!(
        r"
version: 1
pipelines:
  - name: drift
    source: {{ kind: file, path: '{input}' }}
    sinks: [{{ kind: file, path: '{output}' }}]
    processing: {{ window_size: 100 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks:
          - kind: psi_drift
            config: {{ baseline: '{baseline}', baseline_field: amount, max_psi: 0.1,
                       critical_psi: 0.25 }}
",
        input = path("in.ndjson"),
        output = path("out.ndjson"),
        baseline = path("baseline.json"),
    ))
    .expect("a pipeline file");

    let mut readings = Vec::new();
    for _ in 0..2 {
        let _ = fs::remove_file(directory.join("out.ndjson"));
        let engine = Engine::builder()
            .provider(&StandardProvider)
            .build()
            .expect("an engine");
        let cancel = CancellationToken::new();
        let running = engine.start(&file, &cancel).expect("the pipeline starts");
        let text = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let text = fs::read_to_string(directory.join("out.ndjson")).unwrap_or_default();
                if text.ends_with('\n') && text.lines().count() >= 2 {
                    return text;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the results are written");
        cancel.cancel();
        for (name, handle) in running {
            assert!(handle.await.expect("no panic").is_ok(), "{name}");
        }
        let results: Vec<(String, String, Option<f64>)> = text
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("JSON"))
            .map(|result| {
                (
                    result["status"].as_str().expect("a status").to_string(),
                    result["severity"].as_str().expect("a severity").to_string(),
                    result["observed"].as_f64(),
                )
            })
            .collect();
        readings.push(results);
    }

    let first = &readings[0];
    assert_eq!(
        (first[0].0.as_str(), first[0].1.as_str()),
        ("passed", "info")
    );
    assert_eq!(first[0].2, Some(0.0));
    assert_eq!(
        (first[1].0.as_str(), first[1].1.as_str()),
        ("failed", "critical")
    );
    // Reading the same records again gives the same index, to the last digit.
    assert_eq!(readings[0], readings[1]);

    fs::remove_dir_all(&directory).expect("cleanup");
}

#[tokio::test]
async fn refuses_two_parts_that_write_the_same_file() {
    let directory = std::env::temp_dir().join(format!("dqstream-writes-{}", std::process::id()));
    fs::create_dir_all(&directory).expect("a temporary directory");
    let path = |name: &str| directory.join(name).display().to_string();
    fs::write(directory.join("in.ndjson"), "").expect("written");
    let pipeline = |name: &str, position: &str, output: &str| {
        format!(
            r"
  - name: {name}
    source: {{ kind: file, path: '{input}', position_file: '{position}' }}
    sinks: [{{ kind: file, path: '{output}', publish: failed }}, {{ kind: file, path: '{output}.all' }}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio, config: {{ max_null_ratio: 0.1 }} }}]",
            input = path("in.ndjson"),
            position = path(position),
            output = path(output),
        )
    };
    let engine = Engine::builder()
        .provider(&StandardProvider)
        .build()
        .expect("an engine");
    let check = |pipelines: [String; 2]| {
        let yaml = format!("version: 1\npipelines:{}", pipelines.concat());
        let file: PipelinesFile = oneyaml::from_str(&yaml).expect("a pipeline file");
        engine.check(&file).map_err(|e| e.to_string())
    };

    let separate = check([pipeline("a", "p1", "o1"), pipeline("b", "p2", "o2")]);
    assert_eq!(separate, Ok(()));
    let spelled_otherwise = format!("{}/./o1", directory.display());
    for (second, expected) in [
        (pipeline("b", "p2", "o1"), "sinks[0]"),
        (pipeline("b", "p1", "o2"), "source"),
        // The temporary file of another position file.
        (pipeline("b", "p2", "p1.tmp"), "sinks[0]"),
        (
            pipeline("b", "p2", "o2").replace(&path("o2"), &spelled_otherwise),
            "sinks[0]",
        ),
    ] {
        let error = check([pipeline("a", "p1", "o1"), second]).expect_err("refused");
        assert!(
            error.contains("Pipeline 'b'") && error.contains(expected),
            "{error}"
        );
        assert!(error.contains("pipeline 'a'"), "{error}");
    }
    // A state file counts only if a check needs one.
    let kept = |alert_after: &str| {
        let second = pipeline("b", "p2", "o2").replace(
            "kind: null_ratio,",
            &format!("kind: null_ratio,{alert_after}"),
        );
        check([
            pipeline("a", "p1", "o1"),
            format!("{second}\n    state_file: '{}'", path("p1")),
        ])
    };
    assert_eq!(kept(""), Ok(()));
    let error = kept(" alert_after: 2,").expect_err("refused");
    assert!(error.contains("state_file"), "{error}");

    let input = path("in.ndjson");
    let error =
        check([pipeline("a", "in.ndjson", "o1"), pipeline("b", "p2", "o2")]).expect_err("refused");
    assert!(error.contains("is the input"), "{input}: {error}");

    // Its own input is refused, that of another pipeline is not.
    fs::copy(&input, path("o3")).expect("a results file");
    let reads_o3 = pipeline("b", "p2", "o2").replace(&input, &path("o3"));
    assert_eq!(check([pipeline("a", "p1", "o3"), reads_o3.clone()]), Ok(()));
    let error = check([
        pipeline("a", "p1", "o1"),
        reads_o3.replace(&path("o2.all"), &spelled_otherwise.replace("/o1", "/o3")),
    ])
    .expect_err("refused");
    assert!(error.contains("its own results"), "{error}");
    assert!(error.contains("sinks[1]"), "{error}");

    let started = engine
        .start(
            &oneyaml::from_str(&format!(
                "version: 1\npipelines:{}{}",
                pipeline("a", "p1", "o1"),
                pipeline("b", "p2", "o1")
            ))
            .expect("a pipeline file"),
            &CancellationToken::new(),
        )
        .map(|running| running.len());
    assert!(started.is_err(), "nothing is started: {started:?}");
    let _ = fs::remove_dir_all(&directory);
}
