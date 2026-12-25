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
        Self::with(name, false)
    }

    /// With `alerting`, the check alerts after two failing windows, and keeps a state file.
    fn with(name: &str, alerting: bool) -> Self {
        let (state_file, alert_after) = if alerting {
            let path = std::env::temp_dir().join(format!(
                "dqstream-restart-{name}-{}/state.json",
                std::process::id()
            ));
            (
                format!("    state_file: '{}'", path.display()),
                ", alert_after: 2",
            )
        } else {
            (String::new(), "")
        };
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
{state_file}
    source: {{ kind: file, path: '{input}', position_file: '{position}' }}
    sinks: [{{ kind: file, path: '{output}' }}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.amount }}
        checks: [{{ kind: null_ratio{alert_after}, config: {{ max_null_ratio: 0.2 }} }}]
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

    /// The last counted window in the state file, as its last position and the failing windows
    /// in a row up to it.
    fn counted(&self) -> Option<(u64, u64)> {
        let text = fs::read_to_string(self.path("state.json")).ok()?;
        let state: Value = serde_json::from_str(&text).expect("JSON");
        let windows = state["state"]["alerts"][0]["windows"].as_array()?;
        let last = windows.last()?;
        Some((last[0].as_u64()?, last[1].as_u64()?))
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
        for file in [
            "in.ndjson",
            "out.ndjson",
            "position",
            "position.tmp",
            "state.json",
            "state.json.tmp",
        ] {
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
/// stop there, a folder is put where the position is staged, so that it cannot be written.
#[test]
fn killed_during_a_publish() {
    let setup = Setup::new("publish");
    let expected = setup.uninterrupted(40);
    setup.append(0..15);
    let running = setup.start();
    // The first window is done and five records are waiting for the second.
    wait_for(|| setup.committed().as_deref() == Some("9"));
    fs::create_dir(setup.path("position.tmp")).expect("in the way");
    setup.append(15..25);
    wait_for(|| setup.results().len() == 2);
    drop(running);
    assert_eq!(setup.committed().as_deref(), Some("9"));
    fs::remove_dir(setup.path("position.tmp")).expect("removed");

    setup.append(25..40);
    let _running = setup.start();
    wait_for(|| setup.results().len() >= 5);

    // The second window was written again, unchanged.
    assert_eq!(setup.results().len(), 5);
    assert_eq!(by_id(&setup.results()), expected);
}

/// A pipeline that cannot write its position stops, and works once the cause is gone, without a
/// new start of the process.
#[test]
fn a_stopped_pipeline_is_started_again() {
    let setup = Setup::new("again");
    setup.append(0..10);
    let file = fs::read_to_string(setup.path("pipelines.yaml")).expect("read");
    let (head, broken) = file.split_once("  - name").expect("a pipeline");
    let healthy = broken
        .replace(": restart", ": healthy")
        .replace("/position", "/healthy-position")
        .replace("/out.ndjson", "/healthy.ndjson");
    let broken = broken.replace("/position", "/missing/position");
    fs::write(
        setup.path("pipelines.yaml"),
        format!("{head}  - name{broken}  - name{healthy}"),
    )
    .expect("written");
    let log = || fs::read_to_string(setup.path("log")).unwrap_or_default();

    let _running = Process(
        Command::new(env!("CARGO_BIN_EXE_dqstream"))
            .current_dir(&setup.0)
            .env("DQSTREAM_PIPELINES_PATH", setup.path("pipelines.yaml"))
            .env("RUST_LOG", "info")
            .stdout(fs::File::create(setup.path("log")).expect("a log"))
            .spawn()
            .expect("dqstream starts"),
    );
    wait_for(|| log().contains("Starting the pipeline again"));
    assert_eq!(setup.results().len(), 0);
    fs::create_dir(setup.path("missing")).expect("created");

    wait_for(|| setup.results().len() == 1);
}

/// The failing windows in a row and whether it alerts, by the first position of the window.
fn alerts(results: &BTreeMap<String, Value>) -> BTreeMap<u64, (u64, bool)> {
    results
        .values()
        .map(|result| {
            let first = result["window"]["first_position"].as_str().expect("set");
            let alert = &result["alert"];
            (
                first.parse().expect("a number"),
                (
                    alert["consecutive_failures"].as_u64().expect("a count"),
                    alert["firing"].as_bool().expect("set"),
                ),
            )
        })
        .collect()
}

/// The windows up to position 49 are done. Then `staged`, where the new content of a file is
/// written before it replaces the file, is made unwritable while the program runs, the next
/// window is published and the program is killed.
fn killed_after_a_publish(name: &str, staged: &str, counted_at_the_kill: (u64, u64)) {
    let setup = Setup::with(name, true);
    let expected = setup.uninterrupted(60);
    // Three windows pass, then every one fails.
    assert_eq!(
        alerts(&expected).into_values().collect::<Vec<_>>(),
        [
            (0, false),
            (0, false),
            (0, false),
            (1, false),
            (2, true),
            (3, true)
        ]
    );

    setup.append(0..40);
    let running = setup.start();
    wait_for(|| setup.committed().as_deref() == Some("39"));
    drop(running);
    assert_eq!(setup.counted(), Some((39, 1)));

    setup.append(40..50);
    let running = setup.start();
    wait_for(|| setup.committed().as_deref() == Some("49"));
    // A folder of that name cannot be written to as a file.
    fs::create_dir(setup.path(staged)).expect("in the way");
    setup.append(50..60);
    wait_for(|| setup.results().len() == 6 && setup.counted() == Some(counted_at_the_kill));
    drop(running);
    assert_eq!(setup.counted(), Some(counted_at_the_kill));
    assert_eq!(setup.committed().as_deref(), Some("49"));

    // What a kill in the middle of that write would have left behind.
    fs::remove_dir(setup.path(staged)).expect("removed");
    fs::write(setup.path(staged), r#"{"vers"#).expect("written");

    let _running = setup.start();
    wait_for(|| setup.results().len() >= 7);

    // The sixth window was published twice, and counted once.
    assert_eq!(by_id(&setup.results()), expected);
}

/// The state is saved and the position cannot be, so the window is read and counted again.
#[test]
fn counts_a_window_once_when_it_is_published_again() {
    killed_after_a_publish("counted", "position.tmp", (59, 3));
}

#[test]
fn killed_while_the_state_cannot_be_saved() {
    killed_after_a_publish("unsaved", "state.json.tmp", (49, 2));
}
