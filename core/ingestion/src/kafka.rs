// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Kafka source implementation for dqstream.
//!
//! Reads messages from Kafka with `rdkafka::StreamConsumer` and returns one
//! message per [`Source::fetch_one`] call.

use std::time::Duration;

use dqstream_common::{DqsError, RawMessage, Source};
use rdkafka::{
    ClientConfig, Message,
    consumer::{Consumer, StreamConsumer},
};
use tracing::{debug, error, info};

/// How long [`KafkaSource::fetch_one`] waits for a message before returning
/// `Ok(None)`. Keeps the pipeline loop responsive to shutdown signals.
const POLL_TIMEOUT_MS: u64 = 5_000;

/// Configuration required to build a [`KafkaSource`].
#[derive(Debug, Clone)]
pub struct KafkaSourceConfig {
    /// Kafka broker list (e.g. `"localhost:9092"` or `"b1:9092,b2:9092"`).
    pub brokers: String,
    /// Topic to consume from.
    pub topic: String,
    /// Consumer group identifier.
    pub group_id: String,
}

/// A Kafka source backed by an `rdkafka` [`StreamConsumer`].
pub struct KafkaSource {
    consumer: StreamConsumer,
    topic: String,
}

impl std::fmt::Debug for KafkaSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSource")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

impl KafkaSource {
    /// Create a new [`KafkaSource`] and subscribe to the configured topic.
    ///
    /// # Errors
    ///
    /// Returns [`DqsError::Ingestion`] if the consumer cannot be created or subscribed.
    pub fn new(config: KafkaSourceConfig) -> Result<Self, DqsError> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", &config.group_id)
            // Auto-commit disabled — offset tracking is handled by the checkpoint backend.
            .set("enable.auto.commit", "false")
            // Start from earliest unread offset on first run.
            .set("auto.offset.reset", "earliest")
            // Reasonable session/heartbeat timeouts for local dev.
            .set("session.timeout.ms", "30000")
            .set("heartbeat.interval.ms", "3000")
            .create()
            .map_err(|e| {
                DqsError::Ingestion(format!(
                    "Failed to create Kafka consumer for brokers '{}': {e}",
                    config.brokers
                ))
            })?;

        consumer.subscribe(&[config.topic.as_str()]).map_err(|e| {
            DqsError::Ingestion(format!(
                "Failed to subscribe to Kafka topic '{}': {e}",
                config.topic
            ))
        })?;

        info!(
            brokers = %config.brokers,
            topic   = %config.topic,
            group   = %config.group_id,
            "KafkaSource subscribed"
        );

        Ok(Self {
            consumer,
            topic: config.topic,
        })
    }
}

impl Source for KafkaSource {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    /// Fetch the next single message from Kafka.
    ///
    /// Polls for up to [`POLL_TIMEOUT_MS`] ms.
    async fn fetch_one(&self) -> Result<Option<RawMessage>, DqsError> {
        use tokio::time::timeout;

        let poll_timeout = Duration::from_millis(POLL_TIMEOUT_MS);

        match timeout(poll_timeout, self.consumer.recv()).await {
            // Timed out — no message available right now.
            Err(_elapsed) => {
                debug!(topic = %self.topic, "Poll timeout — source idle");
                Ok(None)
            }

            // rdkafka delivered something.
            Ok(kafka_result) => match kafka_result {
                Err(e) => {
                    error!(topic = %self.topic, error = %e, "Kafka consumer error");
                    Err(DqsError::Ingestion(format!(
                        "Kafka error on topic '{}': {e}",
                        self.topic
                    )))
                }

                Ok(borrowed_msg) => {
                    let key = borrowed_msg.key().map(<[u8]>::to_vec);

                    let payload = borrowed_msg.payload().unwrap_or(b"").to_vec();

                    let offset = borrowed_msg.offset();
                    let partition = borrowed_msg.partition();
                    let topic = borrowed_msg.topic().to_owned();

                    debug!(
                        topic     = %topic,
                        partition = partition,
                        offset    = offset,
                        bytes     = payload.len(),
                        "Message received from Kafka"
                    );

                    Ok(Some(RawMessage {
                        key,
                        payload,
                        offset: Some(offset),
                        topic: Some(topic),
                        partition: Some(partition),
                    }))
                }
            },
        }
    }
}
