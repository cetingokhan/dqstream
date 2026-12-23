// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The Kafka side of the driver: topics, the generator and the reader of results.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, bail, ensure};
use rdkafka::{
    ClientConfig, Message,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer},
    types::RDKafkaErrorCode,
};

use crate::{records::Records, schedule::Schedule};

/// Most threads that write records.
const THREADS: u64 = 4;
/// How long the broker may take to create or delete topics; under load it can stall for long.
const ADMIN_PATIENCE: Duration = Duration::from_secs(300);
/// How long the queued records may take to be written.
const FLUSH_PATIENCE: Duration = Duration::from_secs(120);

/// The broker that is measured against.
#[derive(Debug, Clone)]
pub(crate) struct Broker {
    /// Bootstrap address.
    pub address: String,
}

impl Broker {
    /// A client for managing topics, and a runtime to wait for it.
    fn admin(&self) -> Result<(AdminClient<DefaultClientContext>, tokio::runtime::Runtime)> {
        let admin = ClientConfig::new()
            .set("bootstrap.servers", &self.address)
            .set("socket.timeout.ms", "300000")
            .create()?;
        Ok((admin, tokio::runtime::Runtime::new()?))
    }

    /// Creates a topic.
    ///
    /// # Arguments
    ///
    /// * `topic` - its name.
    /// * `partitions` - how many it has.
    /// * `keep_bytes` - how much of each partition is kept, so that a long run does not fill
    ///   the disk; `None` keeps everything.
    pub(crate) fn create(
        &self,
        topic: &str,
        partitions: u64,
        keep_bytes: Option<u64>,
    ) -> Result<()> {
        let (admin, runtime) = self.admin()?;
        let keep = keep_bytes.map_or_else(|| "-1".to_string(), |bytes| bytes.to_string());
        let segment = segment_bytes(keep_bytes).to_string();
        let new = NewTopic::new(
            topic,
            i32::try_from(partitions)?,
            TopicReplication::Fixed(1),
        )
        .set("retention.bytes", &keep)
        .set("segment.bytes", &segment)
        .set("file.delete.delay.ms", "1000");
        for result in runtime.block_on(admin.create_topics([&new], &admin_options()))? {
            if let Err((name, code)) = result {
                bail!("cannot create topic {name}: {code}");
            }
        }
        Ok(())
    }

    /// Deletes topics.
    ///
    /// # Arguments
    ///
    /// * `topics` - their names.
    pub(crate) fn delete(&self, topics: &[String]) -> Result<()> {
        let (admin, runtime) = self.admin()?;
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        runtime.block_on(admin.delete_topics(&names, &admin_options()))?;
        Ok(())
    }

    /// A consumer that reads `topics` from their beginning.
    ///
    /// # Arguments
    ///
    /// * `topics` - what to read.
    /// * `group` - its consumer group.
    pub(crate) fn reader(&self, topics: &[String], group: &str) -> Result<BaseConsumer> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.address)
            .set("group.id", group)
            .set("auto.offset.reset", "earliest")
            .create()?;
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        consumer.subscribe(&names)?;
        Ok(consumer)
    }
}

/// Largest segment of a partition: 128 MiB, or half of what is kept if that is less. The broker
/// drops whole segments and never the one it writes to, so with many partitions large segments
/// would keep much more than was asked for.
///
/// # Arguments
///
/// * `keep_bytes` - how much of the partition is kept; `None` keeps everything.
fn segment_bytes(keep_bytes: Option<u64>) -> u64 {
    /// Smallest segment that Kafka 4 accepts.
    const LEAST: u64 = 1 << 20;
    const MOST: u64 = 128 << 20;
    keep_bytes.map_or(MOST, |keep| (keep / 2).clamp(LEAST, MOST))
}

/// Options of a request to create or delete topics.
fn admin_options() -> AdminOptions {
    AdminOptions::new().request_timeout(Some(ADMIN_PATIENCE))
}

/// What the generator writes, and where.
#[derive(Debug)]
pub(crate) struct Feed<'a> {
    /// The broker written to.
    pub broker: &'a Broker,
    /// One input topic per pipeline.
    pub topics: &'a [String],
    /// Partitions of each topic.
    pub partitions: u64,
    /// When each record is due.
    pub schedule: &'a Schedule,
    /// What the records hold.
    pub records: &'a Records,
    /// Wall clock time of the schedule's start, written into the timestamps.
    pub epoch_ms: i64,
}

impl Feed<'_> {
    /// Writes every record of the schedule. Returns how many milliseconds behind its schedule
    /// the generator fell at worst; 0 if it is not paced.
    ///
    /// # Arguments
    ///
    /// * `start` - when the schedule starts; `None` writes as fast as possible.
    /// * `stop` - set it to give up early.
    pub(crate) fn run(&self, start: Option<Instant>, stop: &AtomicBool) -> Result<u64> {
        let threads = self.schedule.lanes().min(THREADS);
        thread::scope(|scope| {
            let writers: Vec<_> = (0..threads)
                .map(|writer| scope.spawn(move || self.write(writer, threads, start, stop)))
                .collect();
            let mut late = 0;
            for writer in writers {
                let behind = writer.join().map_err(|_| anyhow!("a writer panicked"))??;
                late = late.max(behind);
            }
            Ok(late)
        })
    }

    /// Writes the records of the lanes that belong to one writer.
    ///
    /// # Arguments
    ///
    /// * `writer` - number of this thread.
    /// * `writers` - how many there are; a lane belongs to one of them.
    /// * `start` - when the schedule starts, if paced.
    /// * `stop` - set to give up.
    fn write(
        &self,
        writer: u64,
        writers: u64,
        start: Option<Instant>,
        stop: &AtomicBool,
    ) -> Result<u64> {
        // Its own thread takes the delivery reports as they come; left to pile up, they hold back
        // the writing and with it the schedule.
        let producer: ThreadedProducer<DefaultProducerContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.broker.address)
            .set("linger.ms", "5")
            .set("enable.idempotence", "true")
            .set("queue.buffering.max.kbytes", "65536")
            .create()?;
        let mut slowest = 0;
        let mut written = 0_u64;
        for record in 0..self.schedule.records() {
            let (lane, position) = self.schedule.place(record);
            if lane % writers != writer {
                continue;
            }
            let due = self.schedule.due(record);
            if let Some(start) = start {
                let due = Duration::from_millis(due);
                let mut now = start.elapsed();
                while now < due {
                    thread::sleep(due.saturating_sub(now).min(Duration::from_millis(5)));
                    now = start.elapsed();
                }
                slowest = slowest
                    .max(u64::try_from(now.saturating_sub(due).as_millis()).unwrap_or(u64::MAX));
            }
            let topic = &self.topics[usize::try_from(lane / self.partitions)?];
            let mut message = BaseRecord::<(), [u8]>::to(topic)
                .partition(i32::try_from(lane % self.partitions)?)
                .timestamp(self.epoch_ms + i64::try_from(due)?)
                .payload(self.records.payload(lane, position));
            while let Err((error, back)) = producer.send(message) {
                if error != KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) {
                    return Err(error.into());
                }
                thread::sleep(Duration::from_millis(1));
                message = back;
            }
            written += 1;
            if written.is_multiple_of(1000) && stop.load(Ordering::Relaxed) {
                break;
            }
        }
        // Not `Producer::flush`: in rdkafka 0.36 it counts its timeout down by 100 ms for every
        // delivery report, and so gives up early when there are many.
        let flushed = Instant::now();
        while producer.in_flight_count() > 0 {
            ensure!(
                flushed.elapsed() < FLUSH_PATIENCE,
                "{} records could not be written",
                producer.in_flight_count()
            );
            thread::sleep(Duration::from_millis(1));
        }
        Ok(slowest)
    }
}

/// How fast generator and broker carry records when the reader does nothing: the ceiling of a
/// sustainable rate on this setup.
///
/// # Arguments
///
/// * `feed` - what to write; its topics have to be empty.
pub(crate) fn ceiling(feed: &Feed<'_>) -> Result<f64> {
    let total = feed.schedule.records();
    let consumer = feed
        .broker
        .reader(feed.topics, &format!("{}-ceiling", feed.topics[0]))?;
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    thread::scope(|scope| {
        let writer = scope.spawn(|| feed.run(None, &stop));
        let mut read = 0;
        while read < total {
            if start.elapsed() > Duration::from_secs(600) {
                stop.store(true, Ordering::Relaxed);
                bail!("only {read} of {total} records came back");
            }
            if let Some(Ok(message)) = consumer.poll(Duration::from_millis(100)) {
                std::hint::black_box(message.payload());
                read += 1;
            }
        }
        writer
            .join()
            .map_err(|_| anyhow!("the writer panicked"))??;
        Ok(())
    })?;
    Ok(crate::stats::float(total) / start.elapsed().as_secs_f64())
}

#[cfg(test)]
mod tests {
    use super::segment_bytes;

    #[test]
    fn segments_are_at_most_half_of_what_a_partition_keeps() {
        assert_eq!(segment_bytes(None), 128 << 20);
        assert_eq!(segment_bytes(Some(4 << 30)), 128 << 20);
        assert_eq!(segment_bytes(Some(64 << 20)), 32 << 20);
        assert_eq!(segment_bytes(Some(1)), 1 << 20);
    }
}
