// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Publishes results to a Kafka topic, and returns only when the brokers have them.

use std::time::Duration;

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
use rdkafka::{
    ClientConfig,
    error::KafkaError,
    producer::{FutureProducer, FutureRecord},
};
use serde::Deserialize;

use crate::{Security, errors::classify};

/// How long a result may wait to be delivered before the publish fails.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Most bytes of results queued before their delivery is awaited. It keeps a large batch from
/// filling the client's queue, and from having to arrive as a whole within [`DELIVERY_TIMEOUT`].
const GROUP_BYTES: usize = 4 * 1024 * 1024;

/// A result ready to be sent: its key and its body.
type Message = (String, Vec<u8>);

/// The messages in runs of at most `limit` bytes of keys and bodies, in their order. A message
/// larger than that is a run of its own.
///
/// # Arguments
///
/// * `rest` - all the messages.
/// * `limit` - the most bytes of one run.
fn groups(mut rest: &[Message], limit: usize) -> impl Iterator<Item = &[Message]> {
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let mut bytes = 0;
        let fitting = rest
            .iter()
            .take_while(|(key, body)| {
                bytes += key.len() + body.len();
                bytes <= limit
            })
            .count();
        let (group, after) = rest.split_at(fitting.max(1));
        rest = after;
        Some(group)
    })
}

/// Settings of a `kind: kafka` sink.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaOutputConfig {
    /// Broker list.
    pub connection: String,
    /// Topic the results are written to.
    pub topic: String,
    /// TLS and SASL; a plaintext connection when not set.
    #[serde(default)]
    pub security: Security,
}

/// A Kafka output backed by an idempotent producer.
pub struct KafkaOutput {
    /// Idempotent, so that its own retries neither duplicate nor reorder.
    producer: FutureProducer,
    /// Topic the results go to.
    topic: String,
}

impl std::fmt::Debug for KafkaOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaOutput")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

impl KafkaOutput {
    /// Creates the producer.
    ///
    /// # Arguments
    ///
    /// * `config` - brokers and result topic.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the security settings are refused, and
    /// [`Error::Permanent`] if the producer cannot be created.
    pub fn new(config: KafkaOutputConfig) -> Result<Self, Error> {
        let mut client = ClientConfig::new();
        config.security.apply(&mut client)?;
        let producer: FutureProducer = client
            .set("bootstrap.servers", &config.connection)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set(
                "message.timeout.ms",
                DELIVERY_TIMEOUT.as_millis().to_string(),
            )
            .create()
            .map_err(|e| Error::Permanent(format!("Failed to create Kafka producer: {e}")))?;
        Ok(Self {
            producer,
            topic: config.topic,
        })
    }

    /// An error of publishing, saying whether it may pass.
    ///
    /// # Arguments
    ///
    /// * `error` - what the Kafka client reported.
    fn error(&self, error: &KafkaError) -> Error {
        classify(&format!("cannot publish to topic '{}'", self.topic), error)
    }

    /// Queues the messages together, so that they travel together, then waits for every receipt.
    ///
    /// # Arguments
    ///
    /// * `group` - sent in this order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] or [`Error::Permanent`] if a message could not be queued or
    /// was not delivered.
    async fn send(&self, group: &[Message]) -> Result<(), Error> {
        let mut pending = Vec::with_capacity(group.len());
        for (key, body) in group {
            let record = FutureRecord::to(&self.topic).key(key).payload(body);
            let delivery = self
                .producer
                .send_result(record)
                .map_err(|(e, _)| self.error(&e))?;
            pending.push(delivery);
        }
        for delivery in pending {
            delivery
                .await
                .map_err(|_| Error::Transient("the Kafka producer stopped".into()))?
                .map_err(|(e, _)| self.error(&e))?;
        }
        Ok(())
    }
}

impl Output for KafkaOutput {
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let messages = results
                .iter()
                .map(|result| {
                    let body = serde_json::to_vec(result)
                        .map_err(|e| Error::Permanent(format!("cannot write a result: {e}")))?;
                    // Results of one lane stay in order.
                    let key = format!("{}/{}", result.pipeline, result.window.lane);
                    Ok((key, body))
                })
                .collect::<Result<Vec<Message>, Error>>()?;
            // One group after the other, so the order also holds between them.
            for group in groups(&messages, GROUP_BYTES) {
                self.send(group).await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Message, groups};

    /// Messages with a key of one byte and bodies of these lengths.
    fn messages(bodies: &[usize]) -> Vec<Message> {
        bodies
            .iter()
            .map(|&length| ("k".to_string(), vec![0; length]))
            .collect()
    }

    /// The body lengths of each group.
    fn grouped(bodies: &[usize], limit: usize) -> Vec<Vec<usize>> {
        groups(&messages(bodies), limit)
            .map(|group| group.iter().map(|(_, body)| body.len()).collect())
            .collect()
    }

    #[test]
    fn fills_each_group_up_to_the_limit_and_keeps_the_order() {
        // With their keys the first two are 10 bytes, exactly the limit.
        assert_eq!(
            grouped(&[3, 5, 4, 1, 6], 10),
            [vec![3, 5], vec![4, 1], vec![6]]
        );
    }

    #[test]
    fn a_message_beyond_the_limit_goes_alone() {
        assert_eq!(
            grouped(&[20, 2, 20, 20], 10),
            [vec![20], vec![2], vec![20], vec![20]]
        );
    }

    #[test]
    fn nothing_makes_no_group() {
        assert_eq!(grouped(&[], 10), [] as [Vec<usize>; 0]);
    }
}
