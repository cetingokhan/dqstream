// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `KafkaSource` against a real broker. Run with `./dqdev it`.

use std::{
    env,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dqstream_common::Source;
use dqstream_ingestion::{KafkaSource, KafkaSourceConfig};
use rdkafka::{
    ClientConfig,
    producer::{BaseProducer, BaseRecord, Producer},
};

fn brokers() -> String {
    env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".to_string())
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos();
    format!("{prefix}-{nanos}")
}

fn produce(topic: &str, payloads: &[&str]) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a producer");
    for payload in payloads {
        producer
            .send(BaseRecord::<(), str>::to(topic).payload(payload))
            .expect("the message is queued");
    }
    producer
        .flush(Duration::from_secs(30))
        .expect("the messages are delivered");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn reads_produced_messages_in_order_with_offsets() {
    let topic = unique("it-source");
    let payloads = ["first", "second", "third"];
    produce(&topic, &payloads);

    let source = KafkaSource::new(KafkaSourceConfig {
        brokers: brokers(),
        topic: topic.clone(),
        group_id: unique("it-group"),
    })
    .expect("a source");

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut received = Vec::new();
    while received.len() < payloads.len() {
        assert!(Instant::now() < deadline, "timed out, got {received:?}");
        if let Some(message) = source.fetch_one().await.expect("no consumer error") {
            let text = String::from_utf8(message.payload).expect("UTF-8");
            received.push((message.offset, text));
        }
    }

    let expected: Vec<_> = (0..).map(Some).zip(payloads.map(String::from)).collect();
    assert_eq!(received, expected);
}
