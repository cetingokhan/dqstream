// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary against a real broker. Run with `./dqdev it`.

#![cfg(unix)]

use std::{
    collections::BTreeMap,
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer},
    producer::{BaseProducer, BaseRecord, Producer},
    topic_partition_list::TopicPartitionListElem,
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

/// Creates a topic with so many partitions.
fn create(topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("an admin client");
    let new = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
    let created = tokio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(admin.create_topics([&new], &options))
        .expect("an answer");
    assert!(created.iter().all(Result::is_ok), "{created:?}");
}

/// Produces `count` records into one partition, a tenth of a second apart by their timestamps.
fn produce_into(topic: &str, partition: i32, count: u32) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a producer");
    let now = UNIX_EPOCH.elapsed().expect("a clock").as_millis();
    let now = i64::try_from(now).expect("a time of today");
    for at in 0..count {
        let record = BaseRecord::<(), str>::to(topic)
            .partition(partition)
            .timestamp(now + i64::from(at) * 100)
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
    create(topic, 2);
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
    create(&format!("{topic}.results"), 2);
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

/// Writes a pipeline of so many workers into the folder.
fn with_workers(
    directory: &Path,
    (topic, group): (&str, &str),
    workers: usize,
    (processing, sink): (&str, &str),
    alerts: bool,
) {
    let brokers = brokers();
    // A field that is never there, so that the failing windows in a row are those of the lane.
    let (state, counted) = if alerts {
        (
            "state_file: state.json",
            r"
      - field: missing
        extract: { mode: json_root, rule: $.payload.missing }
        checks:
          - kind: null_ratio
            alert_after: 3
            config: { max_null_ratio: 0.5 }",
        )
    } else {
        ("", "")
    };
    let pipelines = format!(
        r#"
version: 1
pipelines:
  - name: "shared"
    workers: {workers}
    {state}
    source: {{ kind: kafka, connection: "{brokers}", topic: "{topic}", group_id: "{group}" }}
    sinks: [{sink}]
    processing: {{ {processing} }}
    targets:
      - field: amount
        extract: {{ mode: json_root, rule: $.payload.amount }}
        checks:
          - kind: null_ratio
            config: {{ max_null_ratio: 0.5 }}{counted}
"#
    );
    fs::create_dir_all(directory).expect("a temporary directory");
    fs::write(directory.join("pipelines.yaml"), pipelines).expect("the pipeline file");
}

/// Where the tests with a file as the sink write their results.
const INTO_FILE: &str = "{ kind: file, path: results.jsonl }";

/// The results in the file of [`INTO_FILE`] by ID, once there are `count` different ones. One that
/// is there again has to be the same.
fn in_file(directory: &Path, count: usize) -> BTreeMap<String, serde_json::Value> {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let text = fs::read_to_string(directory.join("results.jsonl")).unwrap_or_default();
        // The last line may be half written.
        let whole = text.rsplit_once('\n').map_or("", |(whole, _)| whole);
        let mut results = BTreeMap::new();
        for line in whole.lines() {
            let result: serde_json::Value =
                serde_json::from_str(line).expect("a line is a whole result");
            let id = result["id"].as_str().expect("an id").to_string();
            if let Some(before) = results.insert(id, result.clone()) {
                assert_eq!(before, result);
            }
        }
        if results.len() == count {
            return results;
        }
        let found = results.len();
        assert!(Instant::now() < deadline, "{found} of {count} results");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Reads results until there are `count` different ones, and returns them by ID. One that is
/// there again has to be the same.
fn distinct(topic: &str, count: usize) -> BTreeMap<String, serde_json::Value> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", unique(topic))
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("a consumer");
    consumer.subscribe(&[topic]).expect("a subscription");
    let deadline = Instant::now() + PATIENCE;
    let mut found = BTreeMap::new();
    while found.len() < count {
        assert!(Instant::now() < deadline, "only {} of {count}", found.len());
        let Some(Ok(message)) = consumer.poll(Duration::from_millis(200)) else {
            continue;
        };
        let result: serde_json::Value =
            serde_json::from_slice(message.payload().expect("a body")).expect("JSON");
        let id = result["id"].as_str().expect("an id").to_string();
        if let Some(before) = found.insert(id, result.clone()) {
            assert_eq!(before, result);
        }
    }
    found
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn any_number_of_workers_gives_the_same_results() {
    let topic = unique("it-workers");
    create(&topic, 3);
    for partition in 0..3 {
        produce_into(&topic, partition, 200);
    }
    let windows = [
        ("window_size: 10", 60),
        // The last window of a partition stays open.
        ("window_size: 1000, window_duration: 1s", 57),
    ];
    for (processing, windows) in windows {
        let mut all = Vec::new();
        // Five are more than there are partitions.
        for workers in [1, 3, 5] {
            let group = unique(&format!("{topic}-{workers}"));
            let directory = env::temp_dir().join(&group);
            let into = (processing, INTO_FILE);
            with_workers(&directory, (&topic, &group), workers, into, true);
            let engine = Engine::start(&directory);
            if workers == 5 {
                engine.wait_for("No partition for a worker");
            }
            // Two checks for each window.
            all.push(in_file(&directory, 2 * windows));
            engine.stop();
            let _ = fs::remove_dir_all(directory);
        }
        assert_eq!(all[0], all[1]);
        assert_eq!(all[0], all[2]);
    }
}

/// What `/metrics` answers on the address in the line the engine logs when it serves them.
fn metrics_at(line: &str) -> String {
    let port: String = line
        .split("127.0.0.1:")
        .nth(1)
        .expect("an address in the line")
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("the endpoint");
    write!(stream, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n").expect("sent");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("an answer");
    answer
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn the_metrics_of_several_workers_are_those_of_the_pipeline() {
    let topic = unique("it-metered");
    create(&topic, 3);
    for partition in 0..3 {
        produce_into(&topic, partition, 200);
    }
    let group = unique(&topic);
    let directory = env::temp_dir().join(&group);
    let into = ("window_size: 10", INTO_FILE);
    with_workers(&directory, (&topic, &group), 3, into, false);
    let engine = Engine::start_with(&directory, &[("DQSTREAM_METRICS_ADDRESS", "127.0.0.1:0")]);
    let address = engine.wait_for("Serving metrics");
    // One check and 20 windows for each partition.
    let stored = in_file(&directory, 60);
    assert_eq!(stored.len(), 60);

    // A number that `/metrics` gives for the pipeline.
    let number = |text: &str, series: &str| -> Option<usize> {
        let (_, rest) = text.split_once(series)?;
        rest.lines().next()?.trim().parse().ok()
    };
    let results = r#"dqstream_check_results_total{pipeline="shared",target="amount",check="null_ratio",status="passed"}"#;
    // What the sink received, also what it received twice while the workers joined, and no
    // more: nothing is counted for each worker. The text is written again after a second at most.
    let deadline = Instant::now() + PATIENCE;
    let text = loop {
        let text = metrics_at(&address);
        let written = fs::read_to_string(directory.join("results.jsonl")).unwrap_or_default();
        let counted = number(&text, results).unwrap_or_default();
        if counted >= 60 && counted == written.lines().count() {
            break text;
        }
        assert!(
            Instant::now() < deadline,
            "{} lines and:\n{text}",
            written.lines().count()
        );
        thread::sleep(Duration::from_millis(100));
    };
    let counted = number(&text, results).expect("counted above");
    let windows = number(&text, r#"dqstream_windows_total{pipeline="shared"}"#);
    assert_eq!(windows, Some(counted), "{text}");
    let records = number(&text, r#"dqstream_records_total{pipeline="shared"}"#);
    assert_eq!(records, Some(10 * counted), "{text}");
    // Each partition once, whichever worker reads it.
    for lane in 0..3 {
        let series = format!(
            r#"dqstream_last_result_timestamp_seconds{{pipeline="shared",lane="{lane}"}} "#
        );
        assert_eq!(text.matches(&series).count(), 1, "{series} in:\n{text}");
    }
    assert_eq!(
        text.matches("dqstream_last_result_timestamp_seconds{")
            .count(),
        3,
        "{text}"
    );
    engine.stop();
    let _ = fs::remove_dir_all(directory);
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn a_restart_with_another_number_of_workers_goes_on_from_there() {
    let topic = unique("it-restarts");
    create(&topic, 3);
    let run = |name: &str, workers: usize, windows: usize| {
        let group = format!("{topic}-{name}");
        let directory = env::temp_dir().join(&group);
        let into = ("window_size: 10", INTO_FILE);
        with_workers(&directory, (&topic, &group), workers, into, true);
        let engine = Engine::start(&directory);
        let results = in_file(&directory, 2 * windows);
        engine.stop();
        (results, directory)
    };
    let mut restarted = None;
    for (workers, windows) in [(3, 30), (1, 60), (2, 90), (4, 120)] {
        for partition in 0..3 {
            produce_into(&topic, partition, 100);
        }
        restarted = Some(run("restarted", workers, windows));
    }
    let (restarted, directory) = restarted.expect("four runs");
    let (at_once, other) = run("at-once", 1, 120);
    assert_eq!(restarted, at_once);
    for directory in [directory, other] {
        let _ = fs::remove_dir_all(directory);
    }
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn a_second_instance_with_several_workers_joins_and_leaves() {
    let topic = unique("it-instances");
    let results_topic = format!("{topic}-results");
    create(&topic, 6);
    create(&results_topic, 1);
    let more = || {
        for partition in 0..6 {
            produce_into(&topic, partition, 100);
        }
    };
    let sink = format!(
        r#"{{ kind: kafka, connection: "{}", topic: "{results_topic}" }}"#,
        brokers()
    );
    let start = || {
        let directory = env::temp_dir().join(unique(&topic));
        // The state is not shared by instances, so what alerts could differ.
        let into = ("window_size: 10", sink.as_str());
        with_workers(&directory, (&topic, &topic), 3, into, false);
        let debug = [("RUST_LOG", "info,dqstream_server=debug")];
        (Engine::start_with(&directory, &debug), directory)
    };

    more();
    let (first, first_directory) = start();
    distinct(&results_topic, 60);
    let (second, second_directory) = start();
    more();
    // Six consumers for six partitions, so the second instance gets some.
    produce_until(&second, "Window complete", more);
    second.stop();
    more();
    let windows = end_offsets(&topic, 6) / 10;
    let found = distinct(&results_topic, windows);
    first.stop();

    let mut starts: Vec<(i64, u64)> = found
        .values()
        .map(|result| {
            let (lane, first, _, _) = window(result);
            (lane, first.parse().expect("a position"))
        })
        .collect();
    starts.sort_unstable();
    starts.dedup();
    assert_eq!(starts.len(), windows, "each window once");
    assert!(
        starts.iter().all(|(_, first)| first % 10 == 0),
        "{starts:?}"
    );
    for directory in [first_directory, second_directory] {
        let _ = fs::remove_dir_all(directory);
    }
}

/// Answers every request on the address with 503 until `works`, and with 200 from then on. Gives
/// the results it took, and `None` for each request it refused.
fn flaky_server(
    listener: TcpListener,
    works: Arc<AtomicBool>,
) -> mpsc::Receiver<Option<serde_json::Value>> {
    let (sender, requests) = mpsc::channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.expect("a connection"));
            let mut length = 0;
            let mut line = String::new();
            while reader.read_line(&mut line).expect("a header") > 2 {
                let header = line.to_ascii_lowercase();
                if let Some(value) = header.strip_prefix("content-length:") {
                    length = value.trim().parse().expect("a length");
                }
                line.clear();
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).expect("the body");
            let status = if works.load(Ordering::SeqCst) {
                let _ = sender.send(Some(serde_json::from_slice(&body).expect("JSON")));
                "200 OK"
            } else {
                let _ = sender.send(None);
                "503 Service Unavailable"
            };
            let answer =
                format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            let _ = reader.get_mut().write_all(answer.as_bytes());
        }
    });
    requests
}

#[test]
#[ignore = "needs Kafka: run with ./dqdev it"]
fn no_worker_commits_while_a_sink_fails_and_nothing_is_lost() {
    let topic = unique("it-sink-down");
    create(&topic, 3);
    for partition in 0..3 {
        produce_into(&topic, partition, 100);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let address = listener.local_addr().expect("an address");
    let works = Arc::new(AtomicBool::new(false));
    let requests = flaky_server(listener, Arc::clone(&works));
    let directory = env::temp_dir().join(&topic);
    let sinks = format!("{INTO_FILE}, {{ kind: http, url: \"http://{address}/\" }}");
    let into = ("window_size: 10", sinks.as_str());
    with_workers(&directory, (&topic, &topic), 3, into, true);
    let committed = || -> Vec<Offset> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .set("group.id", &topic)
            .create()
            .expect("a consumer");
        let mut list = TopicPartitionList::new();
        list.add_partition_range(&topic, 0, 2);
        let list = consumer
            .committed_offsets(list, Duration::from_secs(30))
            .expect("the committed offsets");
        list.elements()
            .iter()
            .map(TopicPartitionListElem::offset)
            .collect()
    };

    let engine = Engine::start(&directory);
    for _ in 0..3 {
        let request = requests.recv_timeout(PATIENCE).expect("an attempt");
        assert_eq!(request, None);
    }
    assert_eq!(committed(), [Offset::Invalid; 3]);
    works.store(true, Ordering::SeqCst);
    // Two checks for each of ten windows in three partitions.
    let mut taken = BTreeMap::new();
    while taken.len() < 60 {
        let request = requests.recv_timeout(PATIENCE).expect("a request");
        for result in request
            .iter()
            .flat_map(|body| body.as_array().expect("a list"))
        {
            let id = result["id"].as_str().expect("an id").to_string();
            taken.insert(id, result.clone());
        }
    }
    assert_eq!(taken, in_file(&directory, 60));
    engine.stop();
    assert_eq!(committed(), [Offset::Offset(100); 3]);
    let _ = fs::remove_dir_all(directory);
}

/// Produces with `more` until the engine logs `needle`.
fn produce_until(engine: &Engine, needle: &str, more: impl Fn()) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match engine.log.recv_timeout(Duration::from_millis(500)) {
            Ok(line) if line.contains(needle) => return,
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => more(),
            Err(error) => panic!("the engine has ended: {error}"),
        }
        assert!(Instant::now() < deadline, "no '{needle}' in the log");
    }
}

/// How many records the partitions of a topic have together.
fn end_offsets(topic: &str, partitions: i32) -> usize {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a consumer");
    let ends = (0..partitions).map(|partition| {
        let (_, end) = consumer
            .fetch_watermarks(topic, partition, PATIENCE)
            .expect("the offsets");
        usize::try_from(end).expect("not negative")
    });
    ends.sum()
}
