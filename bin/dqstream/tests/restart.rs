// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The process is killed while it works, and started again. No window result may be lost or
//! changed. The results may be written twice; their IDs tell them apart.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs,
    path::PathBuf,
    process::{Child, Command},
    time::{Duration, Instant},
};

use serde_json::Value;

/// A directory with a pipeline that reads a file and writes windows of ten records.
struct Setup(PathBuf);

impl Setup {
    fn new(name: &str) -> Self {
        let directory =
            std::env::temp_dir().join(format!("dqstream-restart-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("a temporary directory");
        let setup = Self(directory);
        fs::write(
            setup.path("pipelines.yaml"),
            format!(
                "
version: 1
pipelines:
  - name: restart
    source: {{ kind: file, path: '{input}', position_file: '{position}' }}
    sink: {{ kind: file, path: '{output}' }}
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio, config: {{ max_null_ratio: 0.2 }} }}]
",
                input = setup.path("in.ndjson").display(),
                position = setup.path("position").display(),
                output = setup.path("out.ndjson").display(),
            ),
        )
        .expect("written");
        setup
    }

    fn path(&self, file: &str) -> PathBuf {
        self.0.join(file)
    }

    /// Adds records; each window gets a different share of nulls.
    fn append(&self, numbers: std::ops::Range<u32>) {
        let mut lines = fs::read_to_string(self.path("in.ndjson")).unwrap_or_default();
        for number in numbers {
            let null = number % 10 < number / 10;
            let amount = if null { "null" } else { "1" };
            writeln!(lines, "{{\"amount\":{amount}}}").expect("a line");
        }
        fs::write(self.path("in.ndjson"), lines).expect("written");
    }

    fn start(&self) -> Process {
        Process(
            Command::new(env!("CARGO_BIN_EXE_dqstream"))
                .current_dir(&self.0)
                .env("DQSTREAM_PIPELINES_PATH", self.path("pipelines.yaml"))
                .env("RUST_LOG", "warn")
                .spawn()
                .expect("dqstream starts"),
        )
    }

    /// The complete lines of the output file.
    fn results(&self) -> Vec<Value> {
        let text = fs::read_to_string(self.path("out.ndjson")).unwrap_or_default();
        text.split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .map(|line| serde_json::from_str(line).expect("JSON"))
            .collect()
    }

    fn committed(&self) -> Option<String> {
        fs::read_to_string(self.path("position")).ok()
    }

    /// The results of one uninterrupted run over the first `records` records. Leaves the
    /// directory as it was before, so that the interrupted run has the same input path and
    /// with it the same IDs.
    fn uninterrupted(&self, records: u32) -> BTreeMap<String, Value> {
        self.append(0..records);
        let running = self.start();
        wait_for(|| self.results().len() == records as usize / 10);
        drop(running);
        let results = by_id(&self.results());
        // The kill can come between staging a position and renaming it, which leaves the
        // staged file behind.
        for file in ["in.ndjson", "out.ndjson", "position", "position.tmp"] {
            let _ = fs::remove_file(self.path(file));
        }
        results
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Killed, without a chance to clean up, when dropped.
struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A result written twice has to be the same both times.
fn by_id(results: &[Value]) -> BTreeMap<String, Value> {
    let mut seen = BTreeMap::new();
    for result in results {
        let id = result["id"].as_str().expect("an ID").to_string();
        assert_eq!(seen.entry(id).or_insert_with(|| result.clone()), result);
    }
    seen
}

#[test]
fn killed_during_a_window() {
    let setup = Setup::new("window");
    let expected = setup.uninterrupted(40);
    setup.append(0..25);
    let running = setup.start();
    // Two windows are done and five records are waiting for the third.
    wait_for(|| setup.committed().as_deref() == Some("19"));
    drop(running);

    setup.append(25..40);
    let _running = setup.start();
    wait_for(|| setup.results().len() >= 4);

    assert_eq!(by_id(&setup.results()), expected);
}

/// The kill comes after the results are written and before the position is. To make the process
/// stop there, the position is staged in a pipe that nothing reads.
#[cfg(unix)]
#[test]
fn killed_during_a_publish() {
    let setup = Setup::new("publish");
    let expected = setup.uninterrupted(40);
    setup.append(0..25);
    let pipe = setup.path("position.tmp");
    let made = Command::new("mkfifo").arg(&pipe).status().expect("mkfifo");
    assert!(made.success());

    let running = setup.start();
    wait_for(|| setup.results().len() == 2);
    drop(running);
    assert_eq!(setup.committed(), None);
    fs::remove_file(&pipe).expect("removed");

    setup.append(25..40);
    let _running = setup.start();
    wait_for(|| setup.results().len() >= 6);

    // The first two windows were written again, unchanged.
    assert_eq!(setup.results().len(), 6);
    assert_eq!(by_id(&setup.results()), expected);
}
