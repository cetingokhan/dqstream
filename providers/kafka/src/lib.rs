// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The Kafka provider. Everything that needs `librdkafka` lives here.

mod kafka;

pub use kafka::{KafkaProvider, KafkaSource, KafkaSourceConfig};
