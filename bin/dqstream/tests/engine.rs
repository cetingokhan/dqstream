// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary against a real broker. Run with `./dqdev it`.

#![cfg(unix)]

use std::{
    env, fs,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rdkafka::{
    ClientConfig,
    producer::{BaseProducer, BaseRecord, Producer},
};

const WINDOW_SIZE: usize = 10;

/// Stops the engine if a test fails before doing so itself.
struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        // Errors mean the process has already exited.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(lines: &mpsc::Receiver<String>, needle: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match lines.recv_timeout(left) {
            Ok(line) if line.contains(needle) => return,
            Ok(line) => seen.push(line),
            Err(error) => panic!("no '{needle}' in the log ({error}):\n{}", seen.join("\n")),
        }
    }
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn completes_a_window_and_stops_cleanly_on_sigterm() {
    let brokers =
        env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".to_string());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos();
    let topic = format!("it-engine-{nanos}");

    // Producing first also creates the topic.
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("a producer");
    for _ in 0..WINDOW_SIZE {
        producer
            .send(BaseRecord::<(), str>::to(&topic).payload(r#"{"payload":{"amount":1}}"#))
            .expect("the message is queued");
    }
    producer
        .flush(Duration::from_secs(30))
        .expect("the messages are delivered");

    let directory = env::temp_dir().join(&topic);
    fs::create_dir_all(&directory).expect("a temporary directory");
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "it"
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{topic}" }}
    sink: {{ kind: kafka, connection: "{brokers}", topic: "{topic}-results" }}
    processing: {{ window_size: {WINDOW_SIZE} }}
    targets: []
"#
    );
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");

    let mut engine = Engine(
        Command::new(env!("CARGO_BIN_EXE_dqstream"))
            .current_dir(&directory)
            .env("RUST_LOG", "info")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .stdout(Stdio::piped())
            .spawn()
            .expect("the engine starts"),
    );

    let stdout = engine.0.stdout.take().expect("stdout is piped");
    let (sender, lines) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });

    wait_for(&lines, "Window complete");

    let killed = Command::new("kill")
        .args(["-TERM", &engine.0.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(killed.success());

    wait_for(&lines, "dqstream engine shut down");
    let status = engine.0.wait().expect("the engine exits");
    assert!(status.success(), "{status}");

    fs::remove_dir_all(&directory).expect("cleanup");
}
