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
