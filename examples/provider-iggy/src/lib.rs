// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A starting point for an Apache Iggy provider. It is not part of the build; what is missing is
//! in the `README.md` next to it.
//!
//! A partition of the topic is one lane, and the position of a record is its offset. The
//! committed offsets are kept by the Iggy server, under the name of the consumer.

use std::{collections::VecDeque, fmt, time::Duration};

use dqstream_sdk::{BoxFuture, Error, Flow, Provider, Record, RecordHandler, Registry, Source};
use iggy::prelude::{
    Client as _, Consumer, ConsumerOffsetClient as _, Identifier, IggyClient, IggyError,
    IggyMessage, MessageClient as _, PollOptions, PollingStrategy, TopicClient as _,
};
use serde::Deserialize;

/// How long a poll waits when no partition has anything new.
const IDLE_WAIT: Duration = Duration::from_millis(200);

/// Offers the source `iggy`.
#[derive(Debug, Clone, Copy)]
pub struct IggyProvider;

impl Provider for IggyProvider {
    fn name(&self) -> &'static str {
        "iggy"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_source("iggy", |settings| {
            Ok(Box::new(IggySource::new(&settings.parse()?)?))
        })
    }
}

/// Settings of a `kind: iggy` source.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(missing_debug_implementations, reason = "the address holds a password")]
pub struct IggySourceConfig {
    /// The connection string, such as `iggy://user:password@localhost:8090`.
    pub connection: String,
    /// The stream that holds the topic.
    pub stream: String,
    /// The topic to read.
    pub topic: String,
    /// The name the offsets are stored under. Each pipeline needs its own.
    pub consumer: String,
}

/// One partition and how far it was read.
#[derive(Debug)]
struct Partition {
    /// Its number, which is also the lane.
    id: u32,
    /// The offset to read next.
    next: u64,
}

/// Reads all partitions of one Iggy topic.
pub struct IggySource {
    /// The connection; opened by the first poll.
    client: IggyClient,
    /// The stream and the topic, as results report them.
    name: String,
    /// The stream that holds the topic.
    stream: Identifier,
    /// The topic.
    topic: Identifier,
    /// Whose offsets are stored.
    consumer: Consumer,
    /// Empty until the first poll has asked for them.
    partitions: Vec<Partition>,
    /// Index of the partition to ask first, so that a busy one does not keep the others waiting.
    turn: usize,
    /// Messages of one request that were not taken yet, with their lane. It outlives a poll that
    /// is cancelled.
    pending: VecDeque<(u32, IggyMessage)>,
}

impl fmt::Debug for IggySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IggySource")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl IggySource {
    /// Checks the settings. It does not connect; the first poll does.
    ///
    /// # Arguments
    ///
    /// * `config` - as written in the pipeline file.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the connection string or a name is not valid.
    pub fn new(config: &IggySourceConfig) -> Result<Self, Error> {
        let named = |setting: &str, value: &str| {
            Identifier::named(value).map_err(|e| Error::Config(format!("{setting}: {e}")))
        };
        Ok(Self {
            // It holds a password, so neither it nor the reason is quoted.
            client: IggyClient::from_connection_string(&config.connection)
                .map_err(|_| Error::Config("connection is not a valid Iggy address".into()))?,
            name: format!("{}/{}", config.stream, config.topic),
            stream: named("stream", &config.stream)?,
            topic: named("topic", &config.topic)?,
            consumer: Consumer::new(named("consumer", &config.consumer)?),
            partitions: Vec::new(),
            turn: 0,
            pending: VecDeque::new(),
        })
    }

    /// Connects, and finds the partitions and where an earlier run stopped in each.
    async fn start(&mut self) -> Result<(), Error> {
        self.client.connect().await.map_err(|e| self.failed(&e))?;
        let topic = self
            .client
            .get_topic(&self.stream, &self.topic)
            .await
            .map_err(|e| self.failed(&e))?
            .ok_or_else(|| Error::Permanent(format!("iggy topic '{}' not found", self.name)))?;
        let mut partitions = Vec::with_capacity(topic.partitions.len());
        for partition in topic.partitions {
            let stored = self
                .client
                .get_consumer_offset(
                    &self.consumer,
                    &self.stream,
                    &self.topic,
                    Some(partition.id),
                )
                .await
                .map_err(|e| self.failed(&e))?;
            partitions.push(Partition {
                id: partition.id,
                next: stored.map_or(0, |offset| offset.stored_offset + 1),
            });
        }
        // Only when all are known, so that a failure starts over.
        self.partitions = partitions;
        Ok(())
    }

    /// Reads the next messages of one partition into `pending`, or waits a little if no partition
    /// has any.
    async fn read(&mut self) -> Result<(), Error> {
        if self.partitions.is_empty() {
            self.start().await?;
        }
        for _ in 0..self.partitions.len() {
            let turn = self.turn;
            self.turn = (turn + 1) % self.partitions.len();
            let Partition { id, next } = self.partitions[turn];
            // The defaults read at most 1 MiB, answer at once and store no offset.
            let polled = self
                .client
                .poll_messages(
                    &self.stream,
                    &self.topic,
                    id,
                    &self.consumer,
                    &PollingStrategy::offset(next),
                    PollOptions::default(),
                )
                .await
                .map_err(|e| self.failed(&e))?;
            if let Some(last) = polled.messages.last() {
                self.partitions[turn].next = last.header.offset + 1;
                let messages = polled.messages.into_iter();
                self.pending.extend(messages.map(|message| (id, message)));
                return Ok(());
            }
        }
        tokio::time::sleep(IDLE_WAIT).await;
        Ok(())
    }

    /// Says whether trying again may help.
    ///
    /// # Arguments
    ///
    /// * `error` - what the client reported.
    fn failed(&self, error: &IggyError) -> Error {
        let message = format!("iggy topic '{}': {error}", self.name);
        match error {
            IggyError::Unauthenticated
            | IggyError::Unauthorized
            | IggyError::InvalidCredentials
            | IggyError::InvalidUsername
            | IggyError::InvalidPassword
            | IggyError::StreamIdNotFound(_)
            | IggyError::StreamNameNotFound(_)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..) => Error::Permanent(message),
            _ => Error::Transient(message),
        }
    }
}

impl Source for IggySource {
    fn stream(&self) -> &str {
        &self.name
    }

    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            if self.pending.is_empty() {
                self.read().await?;
            }
            let mut count = 0;
            while count < max
                && let Some((lane, message)) = self.pending.front()
            {
                let position = u128::from(message.header.offset);
                // Iggy counts microseconds.
                let record = Record::new(*lane, position, Some(&message.payload))
                    .with_timestamp_ms(i64::try_from(message.header.timestamp / 1000).ok());
                if handler.record(record) == Flow::Stop {
                    // Still at the front, so the next poll hands it over first.
                    break;
                }
                self.pending.pop_front();
                count += 1;
            }
            Ok(count)
        })
    }

    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            for (lane, position) in positions {
                let offset = u64::try_from(*position)
                    .map_err(|_| Error::Permanent(format!("{position} is not an Iggy offset")))?;
                self.client
                    .store_consumer_offset(
                        &self.consumer,
                        &self.stream,
                        &self.topic,
                        Some(*lane),
                        offset,
                    )
                    .await
                    .map_err(|e| self.failed(&e))?;
            }
            Ok(())
        })
    }
}
