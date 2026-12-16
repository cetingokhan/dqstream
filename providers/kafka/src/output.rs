// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Publishes results to a Kafka topic, and returns only when the brokers have them.

use std::time::Duration;

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
use rdkafka::{
    ClientConfig,
    error::KafkaError,
    producer::{FutureProducer, FutureRecord},
    types::RDKafkaErrorCode,
};
use serde::Deserialize;

/// How long a result may wait to be delivered before the publish fails.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Settings of a `kind: kafka` sink.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaOutputConfig {
    /// Broker list.
    pub connection: String,
    /// Topic the results are written to.
    pub topic: String,
}

/// A Kafka output backed by an idempotent producer.
pub struct KafkaOutput {
    producer: FutureProducer,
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
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the producer cannot be created.
    pub fn new(config: KafkaOutputConfig) -> Result<Self, Error> {
        let producer: FutureProducer = ClientConfig::new()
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

    fn error(&self, error: &KafkaError) -> Error {
        let message = format!("cannot publish to topic '{}': {error}", self.topic);
        match error.rdkafka_error_code() {
            Some(
                RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::ClusterAuthorizationFailed
                | RDKafkaErrorCode::MessageSizeTooLarge,
            ) => Error::Permanent(message),
            _ => Error::Transient(message),
        }
    }
}

impl Output for KafkaOutput {
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            // Queue them all first, so they travel together, then wait for every receipt.
            let mut pending = Vec::with_capacity(results.len());
            for result in results {
                let body = serde_json::to_vec(result)
                    .map_err(|e| Error::Permanent(format!("cannot write a result: {e}")))?;
                // Results of one lane stay in order.
                let key = format!("{}/{}", result.pipeline, result.window.lane);
                let record = FutureRecord::to(&self.topic).key(&key).payload(&body);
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
        })
    }
}
