// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The command line of the `dqstream` binary. Needs no Kafka.

use std::{
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

/// An empty folder of its own for a test.
fn folder(name: &str) -> PathBuf {
    let path = env::temp_dir().join(format!("dqstream-cli-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("a temporary folder");
    path
}

fn run(directory: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dqstream"))
        .args(arguments)
        .current_dir(directory)
        .env_remove("DQSTREAM_PIPELINES_PATH")
        .env_remove("DQSTREAM_HEALTH_ADDRESS")
        .env_remove("DQSTREAM_METRICS_ADDRESS")
        .env_remove("DQSTREAM_MEMORY_BUDGET_MIB")
        .env_remove("MISSING_VARIABLE")
        .output()
        .expect("the program runs")
}

/// Writes a pipeline that reads a file, with `sink` as its sink.
fn write_pipeline(directory: &Path, sink: &str) {
    fs::write(directory.join("orders.ndjson"), "{}\n").expect("the input");
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "cli"
    source: {{ kind: file, path: orders.ndjson }}
    sinks: [{sink}]
    processing: {{ window_size: 1 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.5 }}
"#
    );
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn says_its_version() {
    let output = run(&folder("version"), &["--version"]);

    assert!(output.status.success());
    let expected = format!("dqstream {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(text(&output.stdout), expected);
}

#[test]
fn refuses_an_unknown_argument() {
    let output = run(&folder("unknown"), &["--daemon"]);

    assert_eq!(output.status.code(), Some(2));
    assert!(text(&output.stderr).contains("unknown argument '--daemon'"));
}

#[test]
fn checks_a_configuration_without_touching_anything() {
    let directory = folder("check");
    write_pipeline(&directory, "{ kind: file, path: results.ndjson }");

    let output = run(&directory, &["check"]);

    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("configuration is valid: 1 pipeline(s)"));
    assert!(!directory.join("results.ndjson").exists());
}

#[test]
fn reads_the_named_configuration_file() {
    let directory = folder("named");
    let settings = folder("named-settings");
    write_pipeline(&directory, "{ kind: file, path: results.ndjson }");
    fs::rename(
        directory.join("pipelines.yaml"),
        directory.join("other.yaml"),
    )
    .expect("renamed");
    let config = settings.join("dqstream.toml");
    fs::write(&config, "pipelines_path = \"other.yaml\"\n").expect("the configuration");

    let output = run(
        &directory,
        &["check", "--config", &config.display().to_string()],
    );
    assert!(output.status.success(), "{}", text(&output.stderr));

    let output = run(&directory, &["check", "--config", "missing.toml"]);
    assert!(!output.status.success());
    assert!(text(&output.stderr).contains("no configuration file 'missing.toml'"));
}

#[test]
fn says_which_variable_is_not_set() {
    let directory = folder("variable");
    write_pipeline(&directory, "{ kind: file, path: \"${MISSING_VARIABLE}\" }");

    let output = run(&directory, &["check"]);

    assert!(!output.status.success());
    let error = text(&output.stderr);
    assert!(
        error.contains("MISSING_VARIABLE is not set") && error.contains("Pipeline 'cli': sinks[0]"),
        "{error}"
    );
}

/// A pipeline whose check alerts after two failing windows, with `state` as further keys.
fn write_alerting_pipeline(directory: &Path, state: &str) {
    write_pipeline(directory, "{ kind: file, path: results.ndjson }");
    let pipelines = fs::read_to_string(directory.join("pipelines.yaml"))
        .expect("written before")
        .replace(
            "kind: null_ratio",
            "kind: null_ratio\n            alert_after: 2",
        )
        .replace("    source:", &format!("{state}    source:"));
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");
}

#[test]
fn wants_a_state_file_for_alerting_after_several_windows() {
    let directory = folder("no-state");
    write_alerting_pipeline(&directory, "");

    let output = run(&directory, &["check"]);

    assert!(!output.status.success());
    let error = text(&output.stderr);
    assert!(
        error.contains("field 'amount', check 'null_ratio'") && error.contains("state_file"),
        "{error}"
    );

    write_alerting_pipeline(&directory, "    state_file: state.json\n");
    let output = run(&directory, &["check"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(!directory.join("state.json").exists());
}

#[test]
fn stops_at_a_corrupt_state_file_and_says_so() {
    let directory = folder("corrupt-state");
    write_alerting_pipeline(&directory, "    state_file: state.json\n");
    fs::write(directory.join("state.json"), "{\"version\":1,").expect("written");

    let output = run(&directory, &[]);

    // The only pipeline cannot run, so the program ends.
    assert_eq!(output.status.code(), Some(1));
    let log = text(&output.stdout);
    assert!(log.contains("state file 'state.json' is corrupt"), "{log}");
    assert!(!directory.join("results.ndjson").exists());
}

#[test]
fn refuses_settings_that_cannot_fit_in_the_memory_budget() {
    let directory = folder("budget");
    write_pipeline(&directory, "{ kind: file, path: results.ndjson }");

    // The program alone is counted with more than this.
    fs::write(directory.join("config.toml"), "memory_budget_mib = 8\n").expect("the settings");
    for arguments in [&["check"][..], &[]] {
        let output = run(&directory, arguments);

        assert_eq!(output.status.code(), Some(1), "{arguments:?}");
        let error = text(&output.stderr);
        assert!(error.contains("memory_budget_mib is 8"), "{error}");
        assert!(error.contains("pipeline 'cli'"), "{error}");
    }
    assert!(!directory.join("results.ndjson").exists());

    fs::write(directory.join("config.toml"), "memory_budget_mib = 128\n").expect("the settings");
    let output = run(&directory, &["check"]);

    assert!(output.status.success(), "{}", text(&output.stderr));
}

#[test]
fn proposes_a_pipeline_that_can_be_run() {
    let directory = folder("profile");
    let orders: Vec<String> = (0..1000)
        .map(|n| format!("{{\"id\": {n}, \"amount\": {}}}\n", n * 7 % 100))
        .collect();
    fs::write(directory.join("orders.ndjson"), orders.concat()).expect("the input");
    fs::write(
        directory.join("source.yaml"),
        "kind: file # the export\npath: orders.ndjson\n",
    )
    .expect("the source");

    let arguments = ["profile", "source.yaml", "--records", "1000"];
    let output = run(&directory, &arguments);

    assert!(output.status.success(), "{}", text(&output.stderr));
    let report = text(&output.stdout);
    assert!(
        report.contains("amount: integer, missing or null in 0; null_ratio, psi_drift"),
        "{report}"
    );
    fs::write(
        directory.join("config.toml"),
        "pipelines_path = \"profile/pipelines.yaml\"\n",
    )
    .expect("the settings");
    let output = run(&directory, &["check"]);
    assert!(output.status.success(), "{}", text(&output.stderr));

    // What is there is not overwritten.
    let output = run(&directory, &arguments);
    assert_eq!(output.status.code(), Some(1));
    let error = text(&output.stderr);
    assert!(error.contains("exists already"), "{error}");
}

/// The program while it runs; killed when dropped.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Asks the address for `/metrics` and returns the body, or nothing if it did not answer.
fn scrape(address: &str) -> Option<String> {
    let mut stream = TcpStream::connect(address).ok()?;
    write!(stream, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n").ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    let (head, body) = answer.split_once("\r\n\r\n")?;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(
        head.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
        "{head}"
    );
    Some(body.to_string())
}

#[test]
fn serves_what_a_pipeline_stored_on_the_metrics_address() {
    let directory = folder("metrics");
    // The last record breaks the rule, so the last window of the record check fails.
    fs::write(
        directory.join("orders.ndjson"),
        "{\"amount\":1,\"limit\":2}\n{\"amount\":1,\"limit\":2}\n{\"amount\":5,\"limit\":2}\n",
    )
    .expect("the input");
    // The record comes first in the file; its results still come after those of the field.
    let pipelines = r#"
version: 1
pipelines:
  - name: "cli"
    source: { kind: file, path: orders.ndjson }
    sinks:
      - { kind: file, path: failures.ndjson, required: false, publish: failed }
      - { kind: file, path: results.ndjson }
    processing: { window_size: 1 }
    targets:
      - record: order
        fields:
          amount: { mode: json_root, rule: $.amount }
          limit: { mode: json_root, rule: $.limit }
        checks:
          - kind: rule
            config: { expect: amount <= limit, max_violation_ratio: 0 }
      - field: amount
        extract: { mode: json_root, rule: $.amount }
        checks:
          - kind: null_ratio
            config: { max_null_ratio: 0.5 }
"#;
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");

    let mut child = Command::new(env!("CARGO_BIN_EXE_dqstream"))
        .current_dir(&directory)
        .env_remove("DQSTREAM_PIPELINES_PATH")
        .env_remove("DQSTREAM_HEALTH_ADDRESS")
        .env_remove("DQSTREAM_MEMORY_BUDGET_MIB")
        .env("DQSTREAM_METRICS_ADDRESS", "127.0.0.1:0")
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .spawn()
        .expect("the program starts");
    let output = child.stdout.take().expect("its output");
    let _running = Running(child);
    // The log says which port the system picked.
    let (found, address) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if line.contains("Serving metrics")
                && let Some(rest) = line.split("127.0.0.1:").nth(1)
            {
                let port: String = rest.chars().take_while(char::is_ascii_digit).collect();
                let _ = found.send(format!("127.0.0.1:{port}"));
            }
        }
    });
    let address = address
        .recv_timeout(Duration::from_secs(30))
        .expect("the address in the log");

    let wanted = [
        r#"dqstream_windows_total{pipeline="cli"} 3"#,
        r#"dqstream_records_total{pipeline="cli"} 3"#,
        r#"dqstream_malformed_records_total{pipeline="cli"} 0"#,
        r#"dqstream_check_results_total{pipeline="cli",target="amount",check="null_ratio",status="passed"} 3"#,
        r#"dqstream_check_results_total{pipeline="cli",target="order",check="rule",status="passed"} 2"#,
        r#"dqstream_check_results_total{pipeline="cli",target="order",check="rule",status="failed"} 1"#,
        r#"dqstream_check_violations_total{pipeline="cli",target="order",check="rule"} 1"#,
        r#"dqstream_check_failed{pipeline="cli",target="order",check="rule",lane="0"} 1"#,
        r#"dqstream_check_failed{pipeline="cli",target="amount",check="null_ratio",lane="0"} 0"#,
        r#"dqstream_check_observed{pipeline="cli",target="amount",check="null_ratio",lane="0"} 0"#,
        r#"dqstream_check_threshold{pipeline="cli",target="amount",check="null_ratio"} 0.5"#,
        r#"dqstream_pipeline_state{pipeline="cli",state="running"} 1"#,
        r#"dqstream_sink_failures_total{pipeline="cli",sink="sinks[0]"} 0"#,
        r#"dqstream_sink_failures_total{pipeline="cli",sink="sinks[1]"} 0"#,
        r#"dqstream_sink_dropped_results_total{pipeline="cli",sink="sinks[0]"} 0"#,
        r#"dqstream_last_result_timestamp_seconds{pipeline="cli",lane="0"} "#,
    ];
    // The text is written again at most once a second, so the numbers arrive a little later.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let body = scrape(&address).unwrap_or_default();
        let missing: Vec<_> = wanted
            .iter()
            .filter(|line| !body.contains(**line))
            .collect();
        if missing.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "missing {missing:?} in:\n{body}");
        std::thread::sleep(Duration::from_millis(100));
    }
    // The required sink has no series for lost results.
    let body = scrape(&address).unwrap_or_default();
    let required = r#"dqstream_sink_dropped_results_total{pipeline="cli",sink="sinks[1]"}"#;
    assert!(!body.contains(required), "{body}");
    assert!(
        body.contains(r#"dqstream_pipeline_restarts_total{pipeline="cli"} 0"#),
        "{body}"
    );
}

#[test]
fn says_which_address_it_cannot_serve_metrics_on() {
    let directory = folder("metrics-taken");
    write_pipeline(&directory, "{ kind: file, path: results.ndjson }");
    // Taken for as long as the program tries.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = taken.local_addr().expect("its address").to_string();

    let output = Command::new(env!("CARGO_BIN_EXE_dqstream"))
        .current_dir(&directory)
        .env_remove("DQSTREAM_PIPELINES_PATH")
        .env_remove("DQSTREAM_HEALTH_ADDRESS")
        .env_remove("DQSTREAM_MEMORY_BUDGET_MIB")
        .env("DQSTREAM_METRICS_ADDRESS", &address)
        .output()
        .expect("the program runs");

    assert!(!output.status.success());
    let said = text(&output.stderr) + &text(&output.stdout);
    assert!(
        said.contains(&format!("metrics_address {address}")),
        "{said}"
    );
}
