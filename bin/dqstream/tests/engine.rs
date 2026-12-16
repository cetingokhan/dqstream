// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary against a real broker. Run with `./dqdev it`.

#![cfg(unix)]

use std::{
    env, fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rdkafka::{
    ClientConfig, Message,
    consumer::{BaseConsumer, Consumer},
    producer::{BaseProducer, BaseRecord, Producer},
};

const PATIENCE: Duration = Duration::from_secs(60);

/// A running engine; killed if a test fails before stopping it.
struct Engine {
    process: Child,
    log: mpsc::Receiver<String>,
}

impl Engine {
    fn start(directory: &Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_dqstream"))
            .current_dir(directory)
            .env("RUST_LOG", "info")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .stdout(Stdio::piped())
            .spawn()
            .expect("the engine starts");
        let stdout = process.stdout.take().expect("stdout is piped");
        let (sender, log) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self { process, log }
    }

    fn wait_for(&self, needle: &str) {
        let deadline = Instant::now() + PATIENCE;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.log.recv_timeout(left) {
                Ok(line) if line.contains(needle) => return,
                Ok(line) => seen.push(line),
                Err(error) => panic!("no '{needle}' in the log ({error}):\n{}", seen.join("\n")),
            }
        }
    }

    /// Sends `SIGTERM` and expects a clean exit.
    fn stop(mut self) {
        let killed = Command::new("kill")
            .args(["-TERM", &self.process.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(killed.success());
        self.wait_for("dqstream engine shut down");
        let status = self.process.wait().expect("the engine exits");
        assert!(status.success(), "{status}");
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Errors mean the process has already exited.
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn brokers() -> String {
    env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".to_string())
}

/// Produces one record per number; every fifth has a null amount.
fn produce(topic: &str, numbers: std::ops::Range<u32>) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a producer");
    for number in numbers {
        let amount = if number % 5 == 0 { "null" } else { "1" };
        let payload = format!(r#"{{"payload":{{"amount":{amount}}}}}"#);
        producer
            .send(BaseRecord::<(), str>::to(topic).payload(&payload))
            .expect("the message is queued");
    }
    producer
        .flush(Duration::from_secs(30))
        .expect("the messages are delivered");
}

/// Reads `count` results from the start of the results topic.
fn results(topic: &str, count: usize) -> Vec<serde_json::Value> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("{topic}-reader"))
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("a consumer");
    consumer.subscribe(&[topic]).expect("a subscription");

    let deadline = Instant::now() + PATIENCE;
    let mut results = Vec::new();
    while results.len() < count {
        assert!(Instant::now() < deadline, "only got {results:?}");
        if let Some(message) = consumer.poll(Duration::from_millis(200)) {
            // The topic may not exist yet on the first attempts.
            let Ok(message) = message else { continue };
            let payload = message.payload().expect("a result has a body");
            results.push(serde_json::from_slice(payload).expect("JSON"));
        }
    }
    results
}

fn summary(result: &serde_json::Value) -> (String, String, String, f64) {
    let text = |pointer: &str| {
        result
            .pointer(pointer)
            .and_then(serde_json::Value::as_str)
            .expect(pointer)
            .to_string()
    };
    (
        text("/window/first_position"),
        text("/window/last_position"),
        text("/status"),
        result
            .pointer("/observed")
            .and_then(serde_json::Value::as_f64)
            .expect("observed"),
    )
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn publishes_results_and_resumes_after_the_last_published_window() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos();
    let topic = format!("it-engine-{nanos}");
    let results_topic = format!("{topic}-results");
    let brokers = brokers();

    // Two full windows and half of a third. Producing also creates the topic.
    produce(&topic, 0..25);

    let directory = env::temp_dir().join(&topic);
    fs::create_dir_all(&directory).expect("a temporary directory");
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "it"
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{topic}" }}
    sink: {{ kind: kafka, connection: "{brokers}", topic: "{results_topic}" }}
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.payload.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.1 }}
"#
    );
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");

    let engine = Engine::start(&directory);
    let first = results(&results_topic, 2);
    engine.stop();

    let failed = |first: &str, last: &str| (first.into(), last.into(), "failed".into(), 0.2);
    assert_eq!(
        first.iter().map(summary).collect::<Vec<_>>(),
        [failed("0", "9"), failed("10", "19")]
    );

    // The third window is completed after a restart, starting at its first record again.
    produce(&topic, 25..30);
    let engine = Engine::start(&directory);
    let all = results(&results_topic, 3);
    engine.stop();

    assert_eq!(
        all.iter().map(summary).collect::<Vec<_>>(),
        [failed("0", "9"), failed("10", "19"), failed("20", "29")]
    );

    fs::remove_dir_all(&directory).expect("cleanup");
}
