// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Peak resident memory and throughput of the `dqstream` binary against a real broker.

use std::{
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use rdkafka::{
    ClientConfig, Message,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    producer::{BaseProducer, BaseRecord, Producer},
    types::RDKafkaErrorCode,
};

use crate::records::{self, FIELDS};

/// Partitions of the topics that are read.
const PARTITIONS: i32 = 3;
/// Messages per second of the reference load.
const RATE: u32 = 100_000;
/// Records of the steady run: 30 seconds of the reference load.
const STEADY: u32 = 3_000_000;
/// Records waiting in the topic for the runs that catch up; a multiple of every window size.
const BACKLOG: u32 = 1_500_000;
/// How long a run may take before it counts as failed.
const PATIENCE: Duration = Duration::from_secs(600);

/// Measures the engine under a steady load and while it catches up on a backlog.
pub(crate) fn run() -> Result<()> {
    let brokers =
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".into());
    let engine = std::env::current_exe()?.with_file_name("dqstream");
    ensure!(
        engine.is_file(),
        "{} is missing: build it with cargo build --release -p dqstream",
        engine.display()
    );
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let bench = Bench {
        brokers,
        engine,
        directory: std::env::temp_dir().join(format!("dqstream-bench-{stamp}")),
        name: format!("bench-{stamp}"),
    };
    fs::create_dir_all(&bench.directory)?;
    println!("engine: 1 pipeline, {PARTITIONS} partitions, 5 fields, 1024 B records");

    let steady = bench.topic("steady", PARTITIONS)?;
    bench.steady(&steady)?;
    bench.delete(&steady)?;

    let backlog = bench.topic("backlog", PARTITIONS)?;
    bench.produce(&backlog, BACKLOG, None)?;
    for window in [1_000, 100_000] {
        bench.catch_up(&backlog, window)?;
    }
    bench.delete(&backlog)?;
    fs::remove_dir_all(&bench.directory)?;
    Ok(())
}

/// What every measurement needs.
struct Bench {
    /// The Kafka to measure against.
    brokers: String,
    /// The `dqstream` binary.
    engine: PathBuf,
    /// Where the engine is run, with its configuration and log.
    directory: PathBuf,
    /// Prefix of this run's topics and groups.
    name: String,
}

/// A running engine; killed when dropped.
struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        // Errors mean the process has already exited.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Bench {
    /// A client for managing topics, and a runtime to wait for it.
    fn admin(&self) -> Result<(AdminClient<DefaultClientContext>, tokio::runtime::Runtime)> {
        let admin = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()?;
        Ok((admin, tokio::runtime::Runtime::new()?))
    }

    /// Creates a topic of this run and returns its name.
    ///
    /// # Arguments
    ///
    /// * `suffix` - added to the prefix of this run.
    /// * `partitions` - how many to create.
    fn topic(&self, suffix: &str, partitions: i32) -> Result<String> {
        let topic = format!("{}-{suffix}", self.name);
        let (admin, runtime) = self.admin()?;
        // The broker must not delete records while they are being measured.
        let new = NewTopic::new(&topic, partitions, TopicReplication::Fixed(1))
            .set("retention.bytes", "-1");
        for result in runtime.block_on(admin.create_topics([&new], &AdminOptions::new()))? {
            if let Err((name, code)) = result {
                bail!("cannot create topic {name}: {code}");
            }
        }
        Ok(topic)
    }

    /// Deletes a topic.
    ///
    /// # Arguments
    ///
    /// * `topic` - full name of the topic.
    fn delete(&self, topic: &str) -> Result<()> {
        let (admin, runtime) = self.admin()?;
        runtime.block_on(admin.delete_topics(&[topic], &AdminOptions::new()))?;
        Ok(())
    }

    /// Writes `count` records, spread evenly over the partitions, at most `rate` per second.
    /// Returns the rate that was reached.
    ///
    /// # Arguments
    ///
    /// * `topic` - where to write.
    /// * `count` - how many records.
    /// * `rate` - the most records per second; `None` writes as fast as possible.
    fn produce(&self, topic: &str, count: u32, rate: Option<u32>) -> Result<f64> {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("linger.ms", "5")
            .create()?;
        let sample = records::sample();
        let start = Instant::now();
        for (number, payload) in (0..count).zip(sample.iter().cycle()) {
            let partition = i32::try_from(number % PARTITIONS.unsigned_abs())?;
            let mut record = BaseRecord::<(), [u8]>::to(topic)
                .partition(partition)
                .payload(payload.as_slice());
            while let Err((error, back)) = producer.send(record) {
                if error != KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) {
                    return Err(error.into());
                }
                producer.poll(Duration::from_millis(5));
                record = back;
            }
            if number % 1000 == 999 {
                producer.poll(Duration::ZERO);
                if let Some(rate) = rate {
                    let due = Duration::from_secs_f64(f64::from(number + 1) / f64::from(rate));
                    thread::sleep(due.saturating_sub(start.elapsed()));
                }
            }
        }
        producer.flush(Duration::from_secs(60))?;
        Ok(f64::from(count) / start.elapsed().as_secs_f64())
    }

    /// The engine keeps up with the reference load.
    ///
    /// # Arguments
    ///
    /// * `topic` - an empty topic that the load is written to.
    fn steady(&self, topic: &str) -> Result<()> {
        let results = self.topic("steady-results", 1)?;
        let engine = self.start(topic, &results, "steady", 1_000)?;
        let mut watch = Watch::new(&self.brokers, &results)?;
        // Let the engine join its consumer group before the load starts.
        thread::sleep(Duration::from_secs(5));

        let (rate, lag, peak) = thread::scope(|scope| -> Result<_> {
            let load = scope.spawn(|| self.produce(topic, STEADY, Some(RATE)));
            let mut peak = 0;
            while !load.is_finished() {
                watch.poll(Duration::from_millis(100))?;
                peak = peak.max(resident_kib(engine.0.id())?);
            }
            let produced = Instant::now();
            let rate = load
                .join()
                .map_err(|_| anyhow::anyhow!("the load panicked"))??;
            let peak = peak.max(watch.until(u64::from(STEADY), engine.0.id())?);
            Ok((rate, produced.elapsed(), peak))
        })?;
        drop(engine);
        println!(
            "  steady load, window 1000: {rate:.0} records/s offered, all checked {:.1} s after \
             the last one, peak resident {:.0} MiB",
            lag.as_secs_f64(),
            mib(peak)
        );
        self.delete(&results)
    }

    /// The engine works through a backlog as fast as it can, which is when it buffers most.
    ///
    /// # Arguments
    ///
    /// * `topic` - a topic already holding the backlog.
    /// * `window` - records per window of the engine.
    fn catch_up(&self, topic: &str, window: u32) -> Result<()> {
        let group = format!("catch-up-{window}");
        let results = self.topic(&format!("{group}-results"), 1)?;
        let mut watch = Watch::new(&self.brokers, &results)?;
        let start = Instant::now();
        let engine = self.start(topic, &results, &group, window)?;
        let peak = watch.until(u64::from(BACKLOG), engine.0.id())?;
        let seconds = start.elapsed().as_secs_f64();
        drop(engine);
        println!(
            "  catching up on {BACKLOG} records, window {window}: {:.0} records/s, peak resident \
             {:.0} MiB",
            f64::from(BACKLOG) / seconds,
            mib(peak)
        );
        self.delete(&results)
    }

    /// Starts the engine with one pipeline from `topic` to `results`.
    ///
    /// # Arguments
    ///
    /// * `topic` - topic the engine reads.
    /// * `results` - topic it publishes to.
    /// * `group` - added to the run's prefix to form the consumer group.
    /// * `window` - records per window.
    fn start(&self, topic: &str, results: &str, group: &str, window: u32) -> Result<Engine> {
        let Self { brokers, name, .. } = self;
        let mut pipelines = format!(
            "version: 1\n\
             pipelines:\n\
             - name: bench\n  \
               source: {{ kind: kafka, connection: '{brokers}', topic: '{topic}', group_id: '{name}-{group}' }}\n  \
               sink: {{ kind: kafka, connection: '{brokers}', topic: '{results}' }}\n  \
               processing: {{ window_size: {window} }}\n  \
               targets:\n"
        );
        for (field, rule) in FIELDS {
            writeln!(
                pipelines,
                "  - {{ field: {field}, extract: {{ mode: json_root, rule: {rule} }}, checks: \
                 [{{ kind: null_ratio, config: {{ max_null_ratio: 0.1 }} }}] }}"
            )?;
        }
        fs::write(self.directory.join("pipelines.yaml"), pipelines)?;
        let log = fs::File::create(self.directory.join("engine.log"))?;
        let child = Command::new(&self.engine)
            .current_dir(&self.directory)
            .env("RUST_LOG", "warn")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .stdout(log)
            .stderr(Stdio::null())
            .spawn()
            .context("cannot start the engine")?;
        Ok(Engine(child))
    }
}

/// Counts the records covered by the published results.
struct Watch {
    /// Reads the result topic.
    consumer: BaseConsumer,
    /// Records covered so far.
    records: u64,
}

impl Watch {
    /// Starts reading the results in `topic` from their beginning.
    ///
    /// # Arguments
    ///
    /// * `brokers` - the Kafka to read from.
    /// * `topic` - the result topic.
    fn new(brokers: &str, topic: &str) -> Result<Self> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", format!("{topic}-watch"))
            .set("auto.offset.reset", "earliest")
            .create()?;
        consumer.subscribe(&[topic])?;
        Ok(Self {
            consumer,
            records: 0,
        })
    }

    /// Takes in the results that have arrived, waiting at most `wait` for the first.
    ///
    /// # Arguments
    ///
    /// * `wait` - how long to wait for the first result.
    fn poll(&mut self, wait: Duration) -> Result<()> {
        let mut wait = wait;
        while let Some(message) = self.consumer.poll(wait) {
            wait = Duration::ZERO;
            let Ok(message) = message else { continue };
            let result: serde_json::Value =
                serde_json::from_slice(message.payload().unwrap_or_default())?;
            // One field is enough: all of them cover the same records.
            if result["target"] == FIELDS[0].0 {
                self.records += result["window"]["record_count"].as_u64().unwrap_or(0);
            }
        }
        Ok(())
    }

    /// Waits until `count` records are covered; returns the largest memory use seen.
    ///
    /// # Arguments
    ///
    /// * `count` - records that have to be covered.
    /// * `process` - process ID of the engine, whose memory is watched.
    fn until(&mut self, count: u64, process: u32) -> Result<u64> {
        let deadline = Instant::now() + PATIENCE;
        let mut peak = resident_kib(process)?;
        while self.records < count {
            ensure!(
                Instant::now() < deadline,
                "only {} of {count} records were checked",
                self.records
            );
            self.poll(Duration::from_millis(100))?;
            peak = peak.max(resident_kib(process)?);
        }
        Ok(peak)
    }
}

/// Resident memory of a process: the peak where the system records it, else the current value.
///
/// # Arguments
///
/// * `process` - process ID.
fn resident_kib(process: u32) -> Result<u64> {
    let status = Path::new("/proc").join(process.to_string()).join("status");
    let text = if status.is_file() {
        fs::read_to_string(status)?
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .map(|value| value.trim_end_matches("kB").to_string())
            .context("the engine has stopped")?
    } else {
        let output = Command::new("ps")
            .args(["-o", "rss=", "-p", &process.to_string()])
            .output()?;
        String::from_utf8(output.stdout)?
    };
    text.trim().parse().context("the engine has stopped")
}

/// Kibibytes as mebibytes.
///
/// # Arguments
///
/// * `kib` - an amount of memory in kibibytes.
fn mib(kib: u64) -> f64 {
    f64::from(u32::try_from(kib).unwrap_or(u32::MAX)) / 1024.0
}
