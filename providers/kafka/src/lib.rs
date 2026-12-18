// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The Kafka provider. Everything that needs `librdkafka` lives here.

mod absence;
#[cfg(test)]
mod conformance;
mod errors;
mod kafka;
mod output;
mod rebalance;
mod security;

pub use kafka::{KafkaProvider, KafkaSource, KafkaSourceConfig};
pub use output::{KafkaOutput, KafkaOutputConfig};
pub use security::{Mechanism, Protocol, Secret, Security};
