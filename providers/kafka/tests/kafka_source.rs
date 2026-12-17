// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `KafkaSource` against a real broker. Run with `./dqdev it`.

use std::{
    env,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dqstream_provider_kafka::{KafkaSource, KafkaSourceConfig, Security};
use dqstream_sdk::{Record, RecordHandler, Source};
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

/// Keeps what it is shown, which only a test may do.
#[derive(Default)]
struct Seen(Vec<(u32, u128, String)>);

impl RecordHandler for Seen {
    fn record(&mut self, record: Record<'_>) {
        let text = String::from_utf8(record.payload.to_vec()).expect("UTF-8");
        self.0.push((record.lane, record.position, text));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn standing_by_loses_and_repeats_nothing() {
    let topic = unique("it-stand-by");
    let payloads: Vec<String> = (0..500).map(|n| n.to_string()).collect();
    let borrowed: Vec<&str> = payloads.iter().map(String::as_str).collect();
    produce(&topic, &borrowed);

    let mut source = KafkaSource::new(KafkaSourceConfig {
        connection: brokers(),
        topic: topic.clone(),
        group_id: unique("it-group"),
        security: Security::default(),
    })
    .expect("a source");

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = Seen::default();
    while seen.0.len() < payloads.len() {
        assert!(
            Instant::now() < deadline,
            "timed out after {}",
            seen.0.len()
        );
        source.poll(70, &mut seen).await.expect("no consumer error");
        let stand_by = tokio::time::timeout(Duration::from_millis(700), source.stand_by()).await;
        assert!(stand_by.is_err(), "{stand_by:?}");
    }

    let positions: Vec<u128> = seen.0.iter().map(|record| record.1).collect();
    assert_eq!(positions, (0..500).collect::<Vec<u128>>());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn reads_produced_messages_in_order_with_offsets() {
    let topic = unique("it-source");
    let payloads = ["first", "second", "third"];
    produce(&topic, &payloads);

    let mut source = KafkaSource::new(KafkaSourceConfig {
        connection: brokers(),
        topic: topic.clone(),
        group_id: unique("it-group"),
        security: Security::default(),
    })
    .expect("a source");

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = Seen::default();
    while seen.0.len() < payloads.len() {
        assert!(Instant::now() < deadline, "timed out, got {:?}", seen.0);
        source
            .poll(payloads.len(), &mut seen)
            .await
            .expect("no consumer error");
    }

    let expected: Vec<_> = (0..)
        .zip(payloads)
        .map(|(position, text)| (0, position, text.to_string()))
        .collect();
    assert_eq!(seen.0, expected);
    source.commit(0, 2).await.expect("the offset is committed");
}
