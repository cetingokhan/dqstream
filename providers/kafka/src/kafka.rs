// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Kafka source implementation for dqstream.
//!
//! Reads messages from Kafka with `rdkafka::StreamConsumer` and lends them to the engine
//! without copying.

use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use dqstream_sdk::{
    BoxFuture, Error, Flow, Headers, Provider, Record, RecordHandler, Registry, Source,
};

use crate::{
    KafkaOutput, Security,
    absence::{Absence, ask},
    errors::classify,
    output::Refusals,
    rebalance::Rebalances,
};
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{BorrowedMessage, Headers as _, OwnedMessage},
    types::RDKafkaErrorCode as Code,
};
use serde::Deserialize;
use tracing::{info, warn};

/// How long [`KafkaSource`] waits for the first message of a poll.
const POLL_TIMEOUT: Duration = Duration::from_secs(5);

/// Kibibytes `librdkafka` is asked to read ahead; it may overshoot by one fetch. Its default of
/// 64 MiB fills up whenever the engine is behind, and would be most of the memory the process
/// uses. With less than one fetch brings, a consumer of many partitions waits for a broker that is
/// not on the same machine, see `docs/decisions.md`.
const PREFETCH_KIB: usize = 16 * 1024;

/// The least a source reads ahead, however many share [`PREFETCH_KIB`]. So more than four take more
/// in all.
const LEAST_PREFETCH_KIB: usize = 4 * 1024;

/// The most one fetch brings, from all partitions together. `librdkafka` would lower it to what a
/// source reads ahead, and partitions that do not fit in a fetch advance unevenly.
const FETCH_BYTES: usize = 16 * 1024 * 1024;

/// What one fetch brings of a partition at most, unless a record is larger: the default of
/// `max.partition.fetch.bytes`, which is not set here.
const FETCH_BYTES_PER_PARTITION: usize = 1024 * 1024;

/// Allowance for what the client itself keeps for each partition it reads. Not derived but taken
/// from a backlog of 24 partitions, whose peak of 64 MiB was above an estimate of 62 MiB without
/// it, see `docs/decisions.md`.
const CLIENT_BYTES_PER_PARTITION: usize = 512 * 1024;

/// How long `librdkafka` waits before reading ahead again once that limit is reached. With its
/// default of a second, a small limit would starve the engine.
const PREFETCH_BACKOFF_MS: &str = "10";

/// The same for a source that reads ahead less than [`PREFETCH_KIB`], because 4 MiB last only a few
/// milliseconds. With the whole read-ahead, asking that often gains nothing.
const SHARED_PREFETCH_BACKOFF_MS: &str = "1";

/// How long one look at the broker lasts while standing by.
const STAND_BY_POLL: Duration = Duration::from_millis(500);

/// How long a commit may take before the consumer is served meanwhile. A commit that waits for a
/// broker that is gone would otherwise keep the consumer from being polled, which is how it
/// hears of a rebalance and how it stays in its group.
const COMMIT_PATIENCE: Duration = Duration::from_secs(1);

/// Settings of a `kind: kafka` source.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaSourceConfig {
    /// Broker list (e.g. `"localhost:9092"` or `"b1:9092,b2:9092"`).
    pub connection: String,
    /// Topic to consume from.
    pub topic: String,
    /// Consumer group identifier.
    pub group_id: String,
    /// TLS and SASL; a plaintext connection when not set.
    #[serde(default)]
    pub security: Security,
}

/// Offers the `kafka` source and output.
#[derive(Debug, Clone, Copy)]
pub struct KafkaProvider;

impl Provider for KafkaProvider {
    fn name(&self) -> &'static str {
        "kafka"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_source("kafka", |settings| {
            Ok(Box::new(KafkaSource::new(settings.parse()?)?))
        })?;
        registry.add_output("kafka", |settings| {
            Ok(Box::new(KafkaOutput::new(settings.parse()?)?))
        })
    }
}

/// Names a topic of some brokers, so that a source and a sink on the same one can be told. Brokers
/// that are listed differently, as `b1` and `b1,b2`, look like different ones.
///
/// # Arguments
///
/// * `brokers` - the broker list; its order does not matter.
/// * `topic` - the topic.
pub(crate) fn endpoint(brokers: &str, topic: &str) -> String {
    let mut brokers: Vec<&str> = brokers.split(',').map(str::trim).collect();
    brokers.sort_unstable();
    format!("{}/{topic}", brokers.join(","))
}

/// Kibibytes that each of several sources reads ahead.
///
/// # Arguments
///
/// * `workers` - how many share the topic.
fn prefetch_kib(workers: NonZeroUsize) -> usize {
    (PREFETCH_KIB / workers).max(LEAST_PREFETCH_KIB)
}

/// A Kafka source backed by an `rdkafka` [`StreamConsumer`].
pub struct KafkaSource {
    /// The subscribed consumer; its context notes what a rebalance takes away.
    consumer: Arc<StreamConsumer<Rebalances>>,
    /// What the consumer was made from, to make it again when the topic is shared.
    config: KafkaSourceConfig,
    /// Kibibytes the consumer reads ahead.
    prefetch_kib: usize,
    /// The topic that is read, as results report it.
    topic: String,
    /// Which topic of which brokers that is, see [`endpoint`].
    endpoint: String,
    /// The topic has been subscribed, which makes the consumer join its group.
    subscribed: bool,
    /// Partitions were paused by [`Source::stand_by`] and have to be resumed.
    paused: bool,
    /// Whether the brokers have said that they do not know the topic.
    absence: Absence,
    /// Failed authentications. Records do not clear them: they can come from one broker while
    /// another, whose partitions are then not read, refuses the consumer.
    refusals: Refusals,
    /// The message the handler did not take, copied out of the buffer of `librdkafka`, to be
    /// handed over first by the next poll.
    kept: Mutex<Option<OwnedMessage>>,
}

/// The headers of a message, which `librdkafka` parses when the first one is asked for.
struct MessageHeaders<'a, M>(&'a M);

impl<M: Message> Headers for MessageHeaders<'_, M> {
    fn last(&self, name: &str) -> Option<&[u8]> {
        let headers = self.0.headers()?;
        (0..headers.count())
            .rev()
            .map(|at| headers.get(at))
            .find(|header| header.key == name)
            .and_then(|header| header.value)
    }
}

impl std::fmt::Debug for KafkaSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSource")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

impl KafkaSource {
    /// Creates the consumer. It joins its group at the first [`Source::poll`], so building a
    /// source, as `dqstream check` does, disturbs nobody.
    ///
    /// # Arguments
    ///
    /// * `config` - brokers, topic and consumer group.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the topic is a pattern or the security settings are refused,
    /// and [`Error::Permanent`] if the consumer cannot be created.
    pub fn new(config: KafkaSourceConfig) -> Result<Self, Error> {
        // librdkafka reads a name that starts with `^` as a pattern and subscribes to every
        // topic that matches, but a lane is a partition number, whatever the topic.
        if config.topic.starts_with('^') {
            return Err(Error::Config(format!(
                "topic '{}': a source reads one topic, not a pattern",
                config.topic
            )));
        }
        let consumer = Self::connect(&config, PREFETCH_KIB, Rebalances::default())?;

        info!(
            brokers = %config.connection,
            topic   = %config.topic,
            group   = %config.group_id,
            "KafkaSource created"
        );

        Ok(Self {
            consumer: Arc::new(consumer),
            endpoint: endpoint(&config.connection, &config.topic),
            topic: config.topic.clone(),
            config,
            prefetch_kib: PREFETCH_KIB,
            subscribed: false,
            paused: false,
            absence: Absence::default(),
            refusals: Refusals::new(),
            kept: Mutex::new(None),
        })
    }

    /// Creates a consumer, which connects but does not join its group yet.
    ///
    /// # Arguments
    ///
    /// * `config` - brokers and consumer group.
    /// * `prefetch_kib` - how much it reads ahead.
    /// * `context` - notes what a rebalance takes away.
    fn connect(
        config: &KafkaSourceConfig,
        prefetch_kib: usize,
        context: Rebalances,
    ) -> Result<StreamConsumer<Rebalances>, Error> {
        let backoff_ms = if prefetch_kib < PREFETCH_KIB {
            SHARED_PREFETCH_BACKOFF_MS
        } else {
            PREFETCH_BACKOFF_MS
        };
        let mut client = ClientConfig::new();
        config.security.apply(&mut client)?;
        client
            .set("bootstrap.servers", &config.connection)
            .set("group.id", &config.group_id)
            // Positions are committed by the engine, after it has published the results.
            .set("enable.auto.commit", "false")
            // The engine tracks the positions; the client's own stored offsets are never used.
            .set("enable.auto.offset.store", "false")
            .set("queued.max.messages.kbytes", prefetch_kib.to_string())
            .set("fetch.queue.backoff.ms", backoff_ms)
            .set("fetch.max.bytes", FETCH_BYTES.to_string())
            // Start from earliest unread offset on first run.
            .set("auto.offset.reset", "earliest")
            // Reasonable session/heartbeat timeouts for local dev.
            .set("session.timeout.ms", "30000")
            .set("heartbeat.interval.ms", "3000")
            .create_with_context(context)
            .map_err(|e| {
                Error::Permanent(format!(
                    "Failed to create Kafka consumer for brokers '{}': {e}",
                    config.connection
                ))
            })
    }

    /// The consumer, for the conformance tests to take a partition away from it.
    #[cfg(test)]
    pub(crate) fn consumer(&self) -> Arc<StreamConsumer<Rebalances>> {
        Arc::clone(&self.consumer)
    }

    /// An error of the consumer, saying whether it may pass. One about an unknown topic is
    /// also noted, for [`KafkaSource::check_topic`].
    ///
    /// The client also calls it a failed authentication when the connection breaks during the
    /// handshake, and does not tell the consumer which it was. So one may pass, and only
    /// refusals that go on are permanent, as for the sink.
    ///
    /// # Arguments
    ///
    /// * `error` - what the Kafka client reported.
    fn consume_error(&self, error: &rdkafka::error::KafkaError) -> Error {
        self.absence.note(error);
        let failed = classify(&format!("Kafka error on topic '{}'", self.topic), error);
        if error.rdkafka_error_code() == Some(Code::Authentication)
            && !self.refusals.record(error.to_string(), Instant::now())
        {
            return Error::Transient(failed.to_string());
        }
        failed
    }

    /// Asks the brokers whether the topic is still there, if there is a doubt and it is time.
    /// The consumer reports a topic that was never there only once, so waiting for further
    /// errors would not do.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the topic is gone.
    async fn check_topic(&self) -> Result<(), Error> {
        let consumer = Arc::clone(&self.consumer);
        let topic = self.topic.clone();
        self.absence
            .settle(&self.topic, move || ask(consumer.client(), &topic))
            .await
    }

    /// Stops or restarts fetching on every partition this consumer has now.
    ///
    /// # Arguments
    ///
    /// * `paused` - `true` stops fetching, `false` restarts it.
    fn set_paused(&mut self, paused: bool) -> Result<(), Error> {
        self.consumer
            .assignment()
            .and_then(|assigned| {
                if paused {
                    self.consumer.pause(&assigned)
                } else {
                    self.consumer.resume(&assigned)
                }
            })
            .map_err(|e| self.consume_error(&e))?;
        self.paused = paused;
        Ok(())
    }

    /// Tells `report` which partitions were taken away since the last call, if any.
    ///
    /// # Arguments
    ///
    /// * `report` - gets their lanes, once.
    fn report_revoked(&self, report: impl FnOnce(&[u32])) {
        let revoked = self.consumer.context().take_revoked();
        if revoked.is_empty() {
            return;
        }
        info!(topic = %self.topic, partitions = ?revoked, "Partitions taken away");
        // Whoever has the partition now reads the message again, and so does this consumer if
        // it comes back.
        self.kept
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take_if(|message| revoked.contains(&message.partition()));
        // A pause outlives the assignment: a partition that was paused by standing by and comes
        // back later would never be read again.
        let mut paused = TopicPartitionList::new();
        for partition in &revoked {
            paused.add_partition(&self.topic, *partition);
        }
        if let Err(e) = self.consumer.resume(&paused) {
            warn!(topic = %self.topic, error = %e, "Cannot resume");
        }
        let lanes: Vec<u32> = revoked
            .iter()
            .filter_map(|partition| u32::try_from(*partition).ok())
            .collect();
        report(&lanes);
    }

    /// Keeps the consumer in its group while something else waits, until it fails. Like standing
    /// by, it pauses the partitions and polls, so that rebalances and the heartbeat are served
    /// and nothing is read.
    ///
    /// Never returns unless a message cannot be put back.
    async fn serve(&mut self) -> Error {
        loop {
            if let Err(e) = self.set_paused(true) {
                warn!(topic = %self.topic, error = %e, "Cannot pause");
                self.paused = true;
            }
            match tokio::time::timeout(STAND_BY_POLL, self.consumer.recv()).await {
                Ok(Ok(message)) => {
                    if let Err(e) = self.give_back(&message) {
                        return e;
                    }
                }
                Ok(Err(_)) => {
                    if let Err(e) = self.skip_queued(false).await {
                        return e;
                    }
                    tokio::time::sleep(STAND_BY_POLL).await;
                }
                Err(_quiet) => {}
            }
        }
    }

    /// Puts back a message that arrived while standing by, to be read again later.
    ///
    /// # Arguments
    ///
    /// * `message` - not handled yet; the consumer is moved back to it.
    fn give_back(&self, message: &BorrowedMessage<'_>) -> Result<(), Error> {
        self.consumer
            .seek(
                message.topic(),
                message.partition(),
                Offset::Offset(message.offset()),
                Duration::from_secs(5),
            )
            .map_err(|e| {
                // Going on would skip the message.
                Error::Permanent(format!("cannot rewind topic '{}': {e}", self.topic))
            })
    }

    /// An error of committing, saying whether it may pass.
    ///
    /// # Arguments
    ///
    /// * `error` - what the Kafka client reported.
    fn commit_error(&self, error: &rdkafka::error::KafkaError) -> Error {
        classify(&format!("cannot commit on topic '{}'", self.topic), error)
    }

    /// Hands over what one `recv` returned. A transient error is kept in `failure` (only the
    /// first), so that the caller can go on reading behind it.
    ///
    /// # Arguments
    ///
    /// * `received` - what the consumer returned: a message or an error.
    /// * `handler` - gets the record.
    /// * `count` - records taken so far; counts the one handed over now, if it is taken.
    /// * `failure` - the first transient error of this poll.
    ///
    /// # Returns
    ///
    /// Whether the poll goes on. An error does not end it.
    ///
    /// # Errors
    ///
    /// Returns the error if it is permanent.
    fn take(
        &self,
        received: Result<BorrowedMessage<'_>, rdkafka::error::KafkaError>,
        handler: &mut dyn RecordHandler,
        count: &mut usize,
        failure: &mut Option<Error>,
    ) -> Result<Flow, Error> {
        match self.hand_over(received, handler) {
            Ok(Flow::Continue) => *count += 1,
            Ok(Flow::Stop) => return Ok(Flow::Stop),
            Err(e @ Error::Transient(_)) => {
                failure.get_or_insert(e);
            }
            Err(e) => return Err(e),
        }
        Ok(Flow::Continue)
    }

    /// Skips the errors that are queued already, so that one burst of them costs one wait. A
    /// message that is there is put back, like in [`Self::give_back`].
    ///
    /// # Arguments
    ///
    /// * `classify` - whether a permanent error ends it; if not, every error is skipped.
    ///
    /// # Errors
    ///
    /// Returns a permanent error if `classify` is set, or [`Error::Permanent`] if a message
    /// cannot be put back.
    async fn skip_queued(&self, classify: bool) -> Result<(), Error> {
        loop {
            tokio::select! {
                biased;
                received = self.consumer.recv() => match received {
                    Ok(message) => self.give_back(&message)?,
                    Err(e) => {
                        let e = self.consume_error(&e);
                        if classify && matches!(e, Error::Permanent(_)) {
                            return Err(e);
                        }
                    }
                },
                () = std::future::ready(()) => return Ok(()),
            }
        }
    }

    /// Lends one message to the handler; the payload stays in the buffer of `librdkafka`. Only
    /// a message that is not taken is copied, and kept for the next poll.
    ///
    /// # Arguments
    ///
    /// * `received` - what the consumer returned: a message or an error.
    /// * `handler` - gets the record, after being told of partitions taken away before it.
    fn hand_over(
        &self,
        received: Result<BorrowedMessage<'_>, rdkafka::error::KafkaError>,
        handler: &mut dyn RecordHandler,
    ) -> Result<Flow, Error> {
        self.report_revoked(|lanes| handler.revoked(lanes));
        let message = received.map_err(|e| self.consume_error(&e))?;
        // A record arrived, so the topic is there.
        self.absence.clear();
        let flow = self.lend(&message, handler)?;
        if flow == Flow::Stop {
            self.keep(message.detach());
        }
        Ok(flow)
    }

    /// Hands over the message that the last poll had to keep, if there is one and its partition
    /// is still ours.
    ///
    /// # Arguments
    ///
    /// * `handler` - gets the record, as it was before.
    ///
    /// # Returns
    ///
    /// Whether it was taken; `None` if there was none.
    fn hand_over_kept(&self, handler: &mut dyn RecordHandler) -> Result<Option<Flow>, Error> {
        let kept = self
            .kept
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(message) = kept else {
            return Ok(None);
        };
        let flow = self.lend(&message, handler)?;
        if flow == Flow::Stop {
            self.keep(message);
        }
        Ok(Some(flow))
    }

    /// Keeps a message for the next poll.
    ///
    /// # Arguments
    ///
    /// * `message` - the one the handler did not take.
    fn keep(&self, message: OwnedMessage) {
        *self.kept.lock().unwrap_or_else(PoisonError::into_inner) = Some(message);
    }

    /// Lends a message to the handler as a record.
    ///
    /// # Arguments
    ///
    /// * `message` - borrowed from the consumer, or the kept one.
    /// * `handler` - gets the record.
    fn lend<M: Message>(
        &self,
        message: &M,
        handler: &mut dyn RecordHandler,
    ) -> Result<Flow, Error> {
        let (Ok(lane), Ok(position)) = (
            u32::try_from(message.partition()),
            u128::try_from(message.offset()),
        ) else {
            return Err(Error::Permanent(format!(
                "Kafka returned a negative partition or offset on topic '{}'",
                self.topic
            )));
        };
        Ok(handler.record(
            Record::new(lane, position, message.payload())
                .with_timestamp_ms(message.timestamp().to_millis())
                .with_headers(&MessageHeaders(message)),
        ))
    }
}

/// Waits for a blocking call, while `service` runs for as long as it takes.
///
/// # Arguments
///
/// * `work` - the blocking call; its result is returned.
/// * `service` - runs alongside, and ends the wait with its error if it ever finishes.
///
/// # Errors
///
/// Returns the error of `service`, and [`Error::Permanent`] if `work` panicked.
async fn wait_serving<T>(
    work: tokio::task::JoinHandle<T>,
    service: impl Future<Output = Error>,
) -> Result<T, Error> {
    tokio::select! {
        biased;
        done = work => {
            done.map_err(|e| Error::Permanent(format!("the commit task failed: {e}")))
        }
        error = service => Err(error),
    }
}

impl Source for KafkaSource {
    fn reads_from(&self) -> Option<String> {
        Some(self.endpoint.clone())
    }

    fn stream(&self) -> &str {
        &self.topic
    }

    /// The consumers of a group split the partitions among them, so only the read-ahead has to be
    /// divided. It is fixed when a consumer is created, so this one is replaced.
    fn share(&mut self, workers: NonZeroUsize) -> Result<(), Error> {
        if self.subscribed {
            // The new consumer would not be subscribed, and never read anything.
            return Err(Error::Config(format!(
                "topic '{}' is being read already and cannot be shared any more",
                self.topic
            )));
        }
        let prefetch_kib = prefetch_kib(workers);
        let context = Rebalances::sharing(self.topic.clone());
        self.consumer = Arc::new(Self::connect(&self.config, prefetch_kib, context)?);
        self.prefetch_kib = prefetch_kib;
        Ok(())
    }

    fn memory_bound(&self, lanes: usize) -> Option<usize> {
        // A fetch lands on top of what was read ahead already.
        let partition = FETCH_BYTES_PER_PARTITION + CLIENT_BYTES_PER_PARTITION;
        Some((self.prefetch_kib * 1024).saturating_add(lanes.saturating_mul(partition)))
    }

    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            if max == 0 {
                return Ok(0);
            }
            if !self.subscribed {
                self.consumer
                    .subscribe(&[self.topic.as_str()])
                    .map_err(|e| {
                        Error::Permanent(format!(
                            "Failed to subscribe to Kafka topic '{}': {e}",
                            self.topic
                        ))
                    })?;
                self.subscribed = true;
            }
            // Left over if the previous call was dropped.
            self.report_revoked(|lanes| handler.revoked(lanes));
            if self.paused {
                self.set_paused(false)?;
            }
            self.check_topic().await?;
            let mut count = 0;
            // A consumer that was not polled while the broker refused connections has queued an
            // error for every attempt, hundreds of them. They count as one: the first is kept to
            // be reported, the rest are skipped, and records behind them are still handed over.
            // The wait for a record goes on after an error, until the time is up: the group may
            // be joined again meanwhile.
            let mut failure = None;
            let until = tokio::time::Instant::now() + POLL_TIMEOUT;
            let mut flow = match self.hand_over_kept(handler)? {
                Some(Flow::Stop) => return Ok(0),
                Some(Flow::Continue) => {
                    count = 1;
                    Flow::Continue
                }
                None => Flow::Continue,
            };
            while count == 0 && flow == Flow::Continue {
                let Ok(received) = tokio::time::timeout_at(until, self.consumer.recv()).await
                else {
                    break;
                };
                flow = self.take(received, handler, &mut count, &mut failure)?;
            }
            if count > 0 {
                // Then take what is already there, without waiting.
                while count < max && flow == Flow::Continue {
                    tokio::select! {
                        biased;
                        received = self.consumer.recv() => {
                            flow = self.take(received, handler, &mut count, &mut failure)?;
                        }
                        () = std::future::ready(()) => break,
                    }
                }
            }
            // A rebalance may have been served without a message after it.
            self.report_revoked(|lanes| handler.revoked(lanes));
            match failure {
                Some(failure) if count == 0 => Err(failure),
                Some(failure) => {
                    warn!(topic = %self.topic, error = %failure, "Source error before records");
                    Ok(count)
                }
                None => Ok(count),
            }
        })
    }

    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let mut offsets = TopicPartitionList::new();
            for &(lane, position) in positions {
                // Kafka stores the next offset to read, not the last one read.
                let next = i64::try_from(position).ok().and_then(|p| p.checked_add(1));
                let (Ok(partition), Some(next)) = (i32::try_from(lane), next) else {
                    return Err(Error::Permanent(format!(
                        "lane {lane} position {position} is not a Kafka offset"
                    )));
                };
                // Not ours any more, and the engine has not heard of it yet. Looked at as late
                // as possible, right before the request: a commit for a partition that moved
                // could overwrite what its new owner stored.
                if self.consumer.context().is_revoked(partition) {
                    continue;
                }
                offsets
                    .add_partition_offset(&self.topic, partition, Offset::Offset(next))
                    .map_err(|e| self.commit_error(&e))?;
            }
            if offsets.count() == 0 {
                return Ok(());
            }
            // Waits for the broker, so that a restart does not read the window again.
            let consumer = Arc::clone(&self.consumer);
            let commit =
                tokio::task::spawn_blocking(move || consumer.commit(&offsets, CommitMode::Sync));
            let service = async {
                tokio::time::sleep(COMMIT_PATIENCE).await;
                self.serve().await
            };
            wait_serving(commit, service)
                .await?
                .map_err(|e| self.commit_error(&e))
        })
    }

    fn stand_by<'a>(
        &'a mut self,
        revoked: &'a mut (dyn FnMut(&[u32]) + Send),
    ) -> BoxFuture<'a, Error> {
        Box::pin(async move {
            loop {
                // Every time round, for partitions assigned in the meantime.
                if let Err(e) = self.set_paused(true) {
                    warn!(topic = %self.topic, error = %e, "Cannot pause");
                    self.paused = true;
                }
                if let Err(e) = self.check_topic().await {
                    return e;
                }
                // Polling keeps the consumer in its group; paused partitions hand out nothing.
                let received = tokio::time::timeout(STAND_BY_POLL, self.consumer.recv()).await;
                self.report_revoked(&mut *revoked);
                match received {
                    Err(_quiet) => {}
                    Ok(Ok(message)) => {
                        self.absence.clear();
                        if let Err(e) = self.give_back(&message) {
                            return e;
                        }
                    }
                    Ok(Err(e)) => match self.consume_error(&e) {
                        e @ Error::Permanent(_) => return e,
                        e => {
                            warn!(topic = %self.topic, error = %e, "Error while standing by");
                            if let Err(e) = self.skip_queued(true).await {
                                return e;
                            }
                            tokio::time::sleep(STAND_BY_POLL).await;
                        }
                    },
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroUsize,
        time::{Duration, Instant},
    };

    use dqstream_sdk::{Error, Flow, Record, RecordHandler, Source};
    use rdkafka::{
        ClientConfig, Offset, TopicPartitionList,
        consumer::{Consumer, ConsumerContext, Rebalance},
        error::KafkaError,
        message::{Header, Message as _, OwnedHeaders, OwnedMessage, Timestamp},
        mocking::MockCluster,
        producer::{BaseProducer, BaseRecord, Producer},
        types::RDKafkaErrorCode,
    };

    use super::{
        KafkaSource, KafkaSourceConfig, LEAST_PREFETCH_KIB, PREFETCH_KIB, Security, endpoint,
        wait_serving,
    };

    #[tokio::test]
    async fn gives_up_only_when_authentication_keeps_failing() {
        let source = || {
            KafkaSource::new(KafkaSourceConfig {
                connection: "127.0.0.1:1".into(),
                topic: "t".into(),
                group_id: "g".into(),
                security: Security::default(),
            })
            .expect("a source")
        };
        let refused = KafkaError::MessageConsumption(RDKafkaErrorCode::Authentication);

        // As from a broker that restarts while the connection is set up.
        let restarted = source();
        for _ in 0..2 {
            let error = restarted.consume_error(&refused);
            assert!(matches!(error, Error::Transient(_)), "{error:?}");
        }

        let source = source();
        let earlier = Instant::now()
            .checked_sub(Duration::from_secs(30))
            .expect("the clock has run that long");
        source.refusals.record("earlier".into(), earlier);
        let error = source.consume_error(&refused);
        assert!(matches!(error, Error::Permanent(_)), "{error:?}");
    }

    #[test]
    fn the_order_of_the_brokers_does_not_make_another_endpoint() {
        assert_eq!(endpoint("b:1, a:1", "t"), endpoint("a:1,b:1", "t"));
        assert_ne!(endpoint("a:1", "t"), endpoint("a:1", "u"));
    }

    #[tokio::test]
    async fn sources_that_share_a_topic_divide_the_read_ahead_down_to_a_least_value() {
        let read_ahead = |workers: Option<usize>| {
            let mut source = KafkaSource::new(KafkaSourceConfig {
                connection: "127.0.0.1:1".into(),
                topic: "t".into(),
                group_id: "g".into(),
                security: Security::default(),
            })
            .expect("a source");
            let one_lane =
                source.memory_bound(2).expect("known") - source.memory_bound(1).expect("known");
            if let Some(workers) = workers {
                let workers = NonZeroUsize::new(workers).expect("not zero");
                source.share(workers).expect("shared");
            }
            source.memory_bound(1).expect("known") - one_lane
        };
        let whole = PREFETCH_KIB * 1024;
        assert_eq!(read_ahead(None), whole);
        assert_eq!(read_ahead(Some(1)), whole);
        assert_eq!(read_ahead(Some(2)), whole / 2);
        assert_eq!(read_ahead(Some(100)), LEAST_PREFETCH_KIB * 1024);
    }

    #[tokio::test]
    async fn a_topic_that_is_being_read_cannot_be_shared_any_more() {
        let mut source = KafkaSource::new(KafkaSourceConfig {
            connection: "127.0.0.1:1".into(),
            topic: "t".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect("a source");
        source.subscribed = true;
        let error = source.share(NonZeroUsize::MIN).expect_err("too late");
        assert!(matches!(error, Error::Config(_)), "{error:?}");
    }

    /// Ignores what it is shown.
    struct Ignore;

    impl RecordHandler for Ignore {
        fn record(&mut self, _: Record<'_>) -> Flow {
            Flow::Continue
        }

        fn revoked(&mut self, _: &[u32]) {}
    }

    /// Takes a record only when it is offered for the second time, and notes what it took: the
    /// position, whether there was a payload, and the header `id`.
    #[derive(Default)]
    struct Reluctant {
        refused: Option<u128>,
        taken: Vec<(u128, bool, Option<Vec<u8>>)>,
    }

    impl RecordHandler for Reluctant {
        fn record(&mut self, record: Record<'_>) -> Flow {
            if self.refused.replace(record.position) != Some(record.position) {
                return Flow::Stop;
            }
            let headers = record.headers.expect("Kafka has headers");
            assert_eq!(headers.last("other"), None);
            let id = headers.last("id").map(<[u8]>::to_vec);
            self.taken
                .push((record.position, record.payload.is_some(), id));
            Flow::Continue
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_message_comes_again_with_its_headers_and_without_a_payload() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        cluster.create_topic("t", 1, 1).expect("a topic");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        let header = |value| Header {
            key: "id",
            value: Some(value),
        };
        let headers = OwnedHeaders::new()
            .insert(header("first"))
            .insert(header("last"));
        producer
            .send(BaseRecord::<(), str>::to("t").payload("v").headers(headers))
            .expect("queued");
        producer
            .send(BaseRecord::<str, str>::to("t").key("deleted"))
            .expect("queued");
        producer.flush(Duration::from_secs(30)).expect("delivered");
        let mut source = KafkaSource::new(KafkaSourceConfig {
            connection: cluster.bootstrap_servers(),
            topic: "t".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect("a source");

        let mut handler = Reluctant::default();
        let deadline = Instant::now() + Duration::from_secs(60);
        while handler.taken.len() < 2 {
            assert!(Instant::now() < deadline, "{:?}", handler.taken);
            let before = handler.taken.len();
            let count = source.poll(10, &mut handler).await.expect("a poll");
            assert_eq!(count, handler.taken.len() - before);
        }
        assert_eq!(
            handler.taken,
            [(0, true, Some(b"last".to_vec())), (1, false, None)]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_record_that_arrives_ends_the_doubt_about_the_topic() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        cluster.create_topic("t", 1, 1).expect("a topic");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        producer
            .send(BaseRecord::<(), str>::to("t").payload("v"))
            .expect("queued");
        producer.flush(Duration::from_secs(30)).expect("delivered");
        let mut source = KafkaSource::new(KafkaSourceConfig {
            connection: cluster.bootstrap_servers(),
            topic: "t".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect("a consumer");
        source.absence.note(&KafkaError::MessageConsumption(
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ));

        let deadline = Instant::now() + Duration::from_secs(30);
        while source.poll(1, &mut Ignore).await.expect("no error") == 0 {
            assert!(Instant::now() < deadline, "no record");
        }

        assert!(!source.absence.is_doubted());
    }

    #[test]
    fn refuses_a_topic_that_is_a_pattern() {
        let refused = KafkaSource::new(KafkaSourceConfig {
            connection: "127.0.0.1:1".into(),
            topic: "^orders.*".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect_err("a refusal");
        assert!(refused.to_string().contains("not a pattern"), "{refused}");
    }

    #[tokio::test]
    async fn commits_nothing_of_a_partition_lost_and_not_yet_reported() {
        // No broker listens here, so a commit that reached for one could not succeed.
        let mut source = KafkaSource::new(KafkaSourceConfig {
            connection: "127.0.0.1:1".into(),
            topic: "t".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect("a consumer");
        let mut lost = TopicPartitionList::new();
        lost.add_partition("t", 3);
        source
            .consumer
            .context()
            .pre_rebalance(&Rebalance::Revoke(&lost));

        source.commit(&[(3, 41)]).await.expect("nothing to commit");
    }

    /// Fills `partitions` partitions of a topic of a mock cluster with one record each.
    ///
    /// # Arguments
    ///
    /// * `cluster` - the mock broker.
    /// * `partitions` - how many partitions the topic has.
    fn filled_topic(
        cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
        partitions: i32,
    ) {
        cluster.create_topic("t", partitions, 1).expect("a topic");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        for partition in 0..partitions {
            producer
                .send(
                    BaseRecord::<(), str>::to("t")
                        .partition(partition)
                        .payload("v"),
                )
                .expect("queued");
        }
        producer.flush(Duration::from_secs(30)).expect("delivered");
    }

    /// A source that has read one record of each of `partitions` partitions.
    ///
    /// # Arguments
    ///
    /// * `cluster` - the mock broker, with the topic filled.
    /// * `partitions` - how many records to wait for.
    async fn source_that_has_read(
        cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>,
        partitions: usize,
    ) -> KafkaSource {
        let mut source = KafkaSource::new(KafkaSourceConfig {
            connection: cluster.bootstrap_servers(),
            topic: "t".into(),
            group_id: "g".into(),
            security: Security::default(),
        })
        .expect("a consumer");
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut seen = 0;
        while seen < partitions {
            assert!(Instant::now() < deadline, "read {seen} of {partitions}");
            seen += source
                .poll(partitions, &mut Ignore)
                .await
                .expect("no error");
        }
        source
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn commits_the_positions_of_every_partition_in_one_call() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, 3);
        let mut source = source_that_has_read(&cluster, 3).await;

        source
            .commit(&[(0, 0), (1, 0), (2, 0)])
            .await
            .expect("committed");

        let mut asked = TopicPartitionList::new();
        for partition in 0..3 {
            asked.add_partition("t", partition);
        }
        let stored = source
            .consumer
            .committed_offsets(asked, Duration::from_secs(30))
            .expect("the stored offsets");
        for element in stored.elements() {
            assert_eq!(
                element.offset(),
                Offset::Offset(1),
                "partition {}",
                element.partition()
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn leaves_a_partition_that_was_taken_away_out_of_the_call() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, 2);
        let mut source = source_that_has_read(&cluster, 2).await;
        let mut lost = TopicPartitionList::new();
        lost.add_partition("t", 1);
        source
            .consumer
            .context()
            .pre_rebalance(&Rebalance::Revoke(&lost));

        source.commit(&[(0, 0), (1, 0)]).await.expect("committed");

        let mut asked = TopicPartitionList::new();
        asked.add_partition("t", 0);
        asked.add_partition("t", 1);
        let stored = source
            .consumer
            .committed_offsets(asked, Duration::from_secs(30))
            .expect("the stored offsets");
        let offsets: Vec<_> = stored
            .elements()
            .iter()
            .map(rdkafka::topic_partition_list::TopicPartitionListElem::offset)
            .collect();
        assert_eq!(offsets, [Offset::Offset(1), Offset::Invalid]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_message_is_forgotten_with_its_partition_only() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, 1);
        let mut source = source_that_has_read(&cluster, 1).await;
        let message = |partition| {
            OwnedMessage::new(
                None,
                None,
                "t".into(),
                Timestamp::NotAvailable,
                partition,
                7,
                None,
            )
        };
        for (lost, left) in [(1, Some(0)), (0, None)] {
            source.keep(message(0));
            let mut partitions = TopicPartitionList::new();
            partitions.add_partition("t", lost);
            source
                .consumer
                .context()
                .pre_rebalance(&Rebalance::Revoke(&partitions));
            source.report_revoked(|_| {});
            let kept = source.kept.get_mut().expect("no poisoned lock").take();
            assert_eq!(kept.map(|message| message.partition()), left);
        }
    }

    #[tokio::test]
    async fn serves_while_a_blocking_call_waits_for_it() {
        let served = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiting = std::sync::Arc::clone(&served);
        let work = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !waiting.load(std::sync::atomic::Ordering::Acquire) {
                assert!(Instant::now() < deadline, "never served");
                std::thread::sleep(Duration::from_millis(10));
            }
            7
        });
        let service = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            served.store(true, std::sync::atomic::Ordering::Release);
            std::future::pending().await
        };

        let done = wait_serving(work, service).await;

        assert_eq!(done.expect("the call's result"), 7);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_commit_that_waits_for_a_broker_ends_when_it_is_back_and_reading_goes_on() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, 1);
        let mut source = source_that_has_read(&cluster, 1).await;
        cluster.broker_down(1).expect("down");

        // One commit, waited for to its end, as the engine does. A commit that is given up runs
        // on in its thread, where it may never get an answer: the runtime of the test would then
        // wait for that thread without end.
        {
            let mut commit = source.commit(&[(0, 0)]);
            let early = tokio::time::timeout(Duration::from_secs(3), &mut commit).await;
            assert!(early.is_err(), "committed with the broker down");
            cluster.broker_up(1).expect("up");
            tokio::time::timeout(Duration::from_secs(60), commit)
                .await
                .expect("the commit ends once the broker is back")
                .expect("committed");
        }

        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        producer
            .send(BaseRecord::<(), str>::to("t").payload("later").partition(0))
            .expect("queued");
        producer.flush(Duration::from_secs(30)).expect("delivered");
        let deadline = Instant::now() + Duration::from_secs(60);
        // The broker may report the lost connection once more.
        while source.poll(1, &mut Ignore).await.unwrap_or(0) == 0 {
            assert!(Instant::now() < deadline, "reading did not go on");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn errors_queued_while_nobody_polled_count_as_one() {
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, 1);
        let mut source = source_that_has_read(&cluster, 1).await;
        // Nobody polls while the broker refuses connections, and an error is queued for every
        // attempt to connect: hundreds, after this long.
        cluster.broker_down(1).expect("down");
        tokio::time::sleep(Duration::from_secs(25)).await;
        cluster.broker_up(1).expect("up");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        producer
            .send(BaseRecord::<(), str>::to("t").payload("later").partition(0))
            .expect("queued");
        producer.flush(Duration::from_secs(30)).expect("delivered");

        let deadline = Instant::now() + Duration::from_secs(60);
        let mut failed = 0;
        loop {
            match source.poll(1, &mut Ignore).await {
                Ok(0) => {}
                Ok(_) => break,
                Err(_) => failed += 1,
            }
            assert!(Instant::now() < deadline, "no record after {failed} errors");
        }

        // The engine waits after each error, up to 30 seconds.
        assert!(failed <= 3, "{failed} errors reported before the record");
    }

    /// What one request for many partitions saves when the broker is far away. Run it with
    /// `./dqdev test -- --ignored commit_round_trips --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a measurement, not a test"]
    async fn commit_round_trips() {
        const PARTITIONS: i32 = 100;
        let cluster = MockCluster::new(1).expect("a mock broker");
        filled_topic(&cluster, PARTITIONS);
        let mut source =
            source_that_has_read(&cluster, usize::try_from(PARTITIONS).expect("a count")).await;
        let positions: Vec<(u32, u128)> = (0..PARTITIONS.unsigned_abs()).map(|p| (p, 0)).collect();

        for rtt in [0, 10, 50] {
            cluster
                .broker_round_trip_time(-1, Duration::from_millis(rtt))
                .expect("a delay");
            let started = Instant::now();
            for one in &positions {
                source
                    .commit(std::slice::from_ref(one))
                    .await
                    .expect("committed");
            }
            let one_by_one = started.elapsed();
            let started = Instant::now();
            source.commit(&positions).await.expect("committed");
            let together = started.elapsed();
            println!(
                "round trip {rtt} ms, {PARTITIONS} partitions: one by one {one_by_one:?}, \
                 together {together:?}"
            );
        }
    }
}
