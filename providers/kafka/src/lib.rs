// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The Kafka provider. Everything that needs `librdkafka` lives here.

mod errors;
mod kafka;
mod output;

pub use kafka::{KafkaProvider, KafkaSource, KafkaSourceConfig};
pub use output::{KafkaOutput, KafkaOutputConfig};
