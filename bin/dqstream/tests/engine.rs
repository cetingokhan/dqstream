// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary against a real broker. Run with `./dqdev it`.

#![cfg(unix)]

use std::{
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer},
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
        Self::start_with(directory, &[])
    }

    fn start_with(directory: &Path, variables: &[(&str, &str)]) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_dqstream"))
            .current_dir(directory)
            .env("RUST_LOG", "info")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .envs(variables.iter().copied())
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

    /// Waits for a line that contains `needle`, and returns it.
    fn wait_for(&self, needle: &str) -> String {
        self.wait_up_to(PATIENCE, needle)
    }

    /// The same, for what takes its own time.
    fn wait_up_to(&self, patience: Duration, needle: &str) -> String {
        let deadline = Instant::now() + patience;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.log.recv_timeout(left) {
                Ok(line) if line.contains(needle) => return line,
                Ok(line) => seen.push(line),
                Err(error) => panic!("no '{needle}' in the log ({error}):\n{}", seen.join("\n")),
            }
        }
    }

    /// Waits for the engine to give up on its own, and returns everything it logged.
    fn failure(mut self, patience: Duration) -> String {
        let deadline = Instant::now() + patience;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.log.recv_timeout(left) {
                Ok(line) => seen.push(line),
                // The output is closed, so the process has ended.
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(error) => panic!("still running ({error}):\n{}", seen.join("\n")),
            }
        }
        let status = self.process.wait().expect("the engine exits");
        assert!(!status.success(), "{status}");
        seen.join("\n")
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
    sinks: [{{ kind: kafka, connection: "{brokers}", topic: "{results_topic}" }}]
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

/// The password of the test user of the secured listener, see `dev/compose.yml`.
const PASSWORD: &str = "dqstream-test-password";

/// A pipeline that reaches both topics over TLS with SASL, and the folder it is in.
fn secured_pipeline(topic: &str, mechanism: &str) -> std::path::PathBuf {
    let brokers = env::var("KAFKA_SECURE_BOOTSTRAP_SERVERS").expect("set by ./dqdev");
    let ca_file = env::var("KAFKA_CA_FILE").expect("set by ./dqdev");
    let security = format!(
        "{{ protocol: sasl_ssl, ca_file: {ca_file}, mechanism: {mechanism}, \
         username: dqstream, password: \"${{TEST_KAFKA_PASSWORD}}\" }}"
    );
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "secured"
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{topic}", security: {security} }}
    sinks: [{{ kind: kafka, connection: "{brokers}", topic: "{topic}-results", security: {security} }}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.payload.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.5 }}
"#
    );
    let directory = env::temp_dir().join(topic);
    fs::create_dir_all(&directory).expect("a temporary directory");
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");
    directory
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

/// The status line that `/readyz` answers with, and the body.
fn readiness(address: &str) -> String {
    let mut stream = TcpStream::connect(address).expect("the health endpoint");
    write!(stream, "GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n").expect("sent");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("an answer");
    answer
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn reads_and_publishes_over_tls_with_sasl() {
    for mechanism in ["PLAIN", "SCRAM-SHA-512"] {
        let topic = unique("it-secured");
        produce(&topic, 0..10);
        let directory = secured_pipeline(&topic, mechanism);

        let engine = Engine::start_with(
            &directory,
            &[
                ("TEST_KAFKA_PASSWORD", PASSWORD),
                ("DQSTREAM_HEALTH_ADDRESS", "127.0.0.1:0"),
            ],
        );
        let line = engine.wait_for("Answering health probes");
        let address = line
            .split("127.0.0.1:")
            .nth(1)
            .map(|rest| {
                let port: String = rest.chars().take_while(char::is_ascii_digit).collect();
                format!("127.0.0.1:{port}")
            })
            .expect("an address in the log");

        let published = results(&format!("{topic}-results"), 1);
        assert_eq!(summary(&published[0]).2, "passed", "{mechanism}");
        let ready = readiness(&address);
        assert!(ready.starts_with("HTTP/1.1 200"), "{mechanism}: {ready}");
        engine.stop();
        let _ = fs::remove_dir_all(directory);
    }
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn does_not_count_as_healthy_with_a_wrong_password() {
    let topic = unique("it-wrong-password");
    produce(&topic, 0..10);
    let directory = secured_pipeline(&topic, "SCRAM-SHA-512");

    let mut engine = Engine::start_with(&directory, &[("TEST_KAFKA_PASSWORD", "wrong")]);

    // The only pipeline gives up, so the process does too and says so.
    engine.wait_for("no pipeline is left running");
    let status = engine.process.wait().expect("the engine exits");
    assert!(!status.success(), "{status}");
    let _ = fs::remove_dir_all(directory);
}

/// Creates a topic with two partitions.
fn two_partitions(topic: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("an admin client");
    let new = NewTopic::new(topic, 2, TopicReplication::Fixed(1));
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
    let created = tokio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(admin.create_topics([&new], &options))
        .expect("an answer");
    assert!(created.iter().all(Result::is_ok), "{created:?}");
}

/// Produces `count` records into one partition.
fn produce_into(topic: &str, partition: i32, count: u32) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a producer");
    for _ in 0..count {
        let record = BaseRecord::<(), str>::to(topic)
            .partition(partition)
            .payload(r#"{"payload":{"amount":1}}"#);
        producer.send(record).expect("the message is queued");
    }
    producer
        .flush(Duration::from_secs(30))
        .expect("the messages are delivered");
}

/// The lane, first and last position and close reason of a result.
fn window(result: &serde_json::Value) -> (i64, String, String, String) {
    let window = &result["window"];
    let text = |key: &str| window[key].as_str().expect(key).to_string();
    (
        window["lane"].as_i64().expect("lane"),
        text("first_position"),
        text("last_position"),
        text("close_reason"),
    )
}

/// An engine that reads a topic of two partitions, has published the first window of ten of
/// each and holds five more records of each in open windows.
fn engine_with_open_windows(topic: &str, processing: &str) -> (Engine, std::path::PathBuf) {
    let brokers = brokers();
    two_partitions(topic);
    for partition in [0, 1] {
        produce_into(topic, partition, 15);
    }
    let directory = env::temp_dir().join(topic);
    fs::create_dir_all(&directory).expect("a temporary directory");
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "moving"
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{topic}" }}
    sinks: [{{ kind: kafka, connection: "{brokers}", topic: "{topic}-results" }}]
    processing: {processing}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.payload.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.5 }}
"#
    );
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");

    // The debug line about an idle source says that everything produced so far has been read.
    let engine = Engine::start_with(&directory, &[("RUST_LOG", "info,dqstream_server=debug")]);
    engine.wait_for("Window complete");
    engine.wait_for("Window complete");
    engine.wait_for("Source idle");
    (engine, directory)
}

/// Joins the group of the engine, as a second instance would, and returns once one of the two
/// partitions has moved to it. It leaves the group when dropped.
fn join_group(topic: &str) -> (BaseConsumer, i32) {
    let member: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", topic)
        .set("enable.auto.commit", "false")
        .create()
        .expect("a consumer");
    member.subscribe(&[topic]).expect("a subscription");

    let deadline = Instant::now() + PATIENCE;
    loop {
        assert!(Instant::now() < deadline, "no partition was assigned");
        let _ = member.poll(Duration::from_millis(100));
        let assigned = member.assignment().expect("an assignment");
        if let [partition] = assigned.elements().as_slice() {
            let partition = partition.partition();
            return (member, partition);
        }
    }
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn a_partition_that_comes_back_starts_a_new_window() {
    let topic = unique("it-moved");
    let results_topic = format!("{topic}-results");
    let (engine, directory) = engine_with_open_windows(&topic, "{ window_size: 10 }");

    // One partition moves to another member, which reads five more records and commits.
    let (other, moved) = join_group(&topic);
    produce_into(&topic, moved, 5);
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset(&topic, moved, Offset::Offset(20))
        .expect("an offset");
    other.commit(&offsets, CommitMode::Sync).expect("committed");
    // It leaves, the partition comes back, and ten more records make a window.
    drop(other);
    produce_into(&topic, moved, 10);

    let published = results(&results_topic, 3);
    engine.stop();
    assert_eq!(
        window(&published[2]),
        (moved.into(), "20".into(), "29".into(), "count".into()),
        "{published:?}"
    );
    let _ = fs::remove_dir_all(directory);
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn the_open_window_of_a_partition_taken_away_is_not_closed_as_idle() {
    let topic = unique("it-taken");
    let results_topic = format!("{topic}-results");
    let (engine, directory) =
        engine_with_open_windows(&topic, "{ window_size: 10, idle_timeout: 20s }");

    let (other, moved) = join_group(&topic);
    let kept = 1 - moved;
    // The window of the partition that stayed closes as idle. The other one was quiet for
    // longer, so it would have been published by now.
    results(&results_topic, 3);
    produce_into(&topic, kept, 10);
    let published = results(&results_topic, 4);
    engine.stop();
    drop(other);

    assert_eq!(
        published[2..].iter().map(window).collect::<Vec<_>>(),
        [
            (kept.into(), "10".into(), "14".into(), "idle".into()),
            (kept.into(), "15".into(), "24".into(), "count".into()),
        ],
        "{published:?}"
    );
    let _ = fs::remove_dir_all(directory);
}

/// A pipeline that reads without authentication and writes to `results_topic` through `sink`,
/// and the folder it is in.
fn pipeline_into(topic: &str, sink: &str) -> std::path::PathBuf {
    let brokers = brokers();
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "sink"
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{topic}" }}
    sinks: [{sink}]
    processing: {{ window_size: 10 }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.payload.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.5 }}
"#
    );
    let directory = env::temp_dir().join(topic);
    fs::create_dir_all(&directory).expect("a temporary directory");
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");
    directory
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn stops_when_only_the_sink_cannot_authenticate() {
    let topic = unique("it-sink-password");
    produce(&topic, 0..10);
    let secured = env::var("KAFKA_SECURE_BOOTSTRAP_SERVERS").expect("set by ./dqdev");
    let ca_file = env::var("KAFKA_CA_FILE").expect("set by ./dqdev");
    let directory = pipeline_into(
        &topic,
        &format!(
            "{{ kind: kafka, connection: \"{secured}\", topic: \"{topic}-results\", security: \
             {{ protocol: sasl_ssl, ca_file: {ca_file}, mechanism: SCRAM-SHA-512, \
             username: dqstream, password: \"${{TEST_KAFKA_PASSWORD}}\" }} }}"
        ),
    );
    let password = "not-the-password-4711";

    let engine = Engine::start_with(
        &directory,
        &[
            ("TEST_KAFKA_PASSWORD", password),
            ("RUST_LOG", "info,dqstream_server=debug"),
        ],
    );
    // Not at the first refusal: the client has to report it again, which takes about a minute.
    let log = engine.failure(Duration::from_secs(300));

    // The source read its records; the sink is what gave up, and says why.
    assert!(log.contains("Window complete"), "{log}");
    let stopping = log
        .lines()
        .find(|line| line.contains("Pipeline stopping"))
        .expect("the pipeline says that it stops");
    let expected = format!("cannot publish to topic '{topic}-results'");
    assert!(stopping.contains(&expected), "{stopping}");
    assert!(stopping.contains("Authentication"), "{stopping}");
    assert!(!log.contains(password), "{log}");
    let _ = fs::remove_dir_all(directory);
}

/// The result topic is made to be missing for good: Kafka refuses to create a topic whose name
/// differs from another's only in `.` and `_`, so the producer keeps hearing that it does not
/// know it.
#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn stops_when_the_result_topic_is_not_there() {
    let topic = unique("it-no-results");
    produce(&topic, 0..10);
    let results_topic = format!("{topic}_results");
    two_partitions(&format!("{topic}.results"));
    let brokers = brokers();
    let directory = pipeline_into(
        &topic,
        &format!("{{ kind: kafka, connection: \"{brokers}\", topic: \"{results_topic}\" }}"),
    );

    let engine = Engine::start(&directory);
    // The client gives a new topic half a minute, and the engine takes longer to be sure.
    let line = engine.wait_up_to(Duration::from_secs(300), "Pipeline stopping");
    let expected = format!("topic '{results_topic}' is gone");
    assert!(line.contains(&expected), "{line}");
    let _ = engine.failure(PATIENCE);
    let _ = fs::remove_dir_all(directory);
}
