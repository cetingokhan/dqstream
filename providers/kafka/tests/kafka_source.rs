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
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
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

/// Keeps what it is shown, which only a test may do: the records, and the lanes taken away.
#[derive(Default)]
struct Seen(Vec<(u32, u128, String)>, Vec<u32>);

impl RecordHandler for Seen {
    fn record(&mut self, record: Record<'_>) {
        let text = String::from_utf8(record.payload.to_vec()).expect("UTF-8");
        self.0.push((record.lane, record.position, text));
    }

    fn revoked(&mut self, lanes: &[u32]) {
        self.1.extend_from_slice(lanes);
    }
}

/// Joins a group as a second consumer and returns once it has one of the two partitions. It
/// leaves the group when dropped.
fn join_group(topic: &str, group: &str) -> BaseConsumer {
    let member: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .expect("a consumer");
    member.subscribe(&[topic]).expect("a subscription");

    let deadline = Instant::now() + Duration::from_secs(60);
    while member.assignment().expect("an assignment").count() != 1 {
        assert!(Instant::now() < deadline, "no partition was assigned");
        let _ = member.poll(Duration::from_millis(100));
    }
    member
}

/// A partition that was paused to stand by, and moved away meanwhile, must not stay paused.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn a_partition_taken_away_while_standing_by_is_read_again_when_it_comes_back() {
    let topic = unique("it-moved-stand-by");
    let group = unique("it-group");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("an admin client");
    let new = NewTopic::new(&topic, 2, TopicReplication::Fixed(1));
    let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));
    let created = admin.create_topics([&new], &options).await;
    assert!(created.expect("an answer").iter().all(Result::is_ok));

    let mut source = KafkaSource::new(KafkaSourceConfig {
        connection: brokers(),
        topic: topic.clone(),
        group_id: group.clone(),
        security: Security::default(),
    })
    .expect("a source");
    // Both partitions are read, so the source has both.
    let mut seen = Seen::default();
    produce_both(&topic, "before");
    read_both(&mut source, &mut seen, "before").await;
    assert_eq!(seen.1, [0; 0]);

    let mut revoked = Vec::new();
    let joined = {
        let (topic, group) = (topic.clone(), group.clone());
        tokio::task::spawn_blocking(move || join_group(&topic, &group))
    };
    let mut note = |lanes: &[u32]| revoked.extend_from_slice(lanes);
    let other = tokio::select! {
        error = source.stand_by(&mut note) => panic!("{error}"),
        other = joined => other.expect("the other consumer joins"),
    };
    // What standing by was dropped before it could report, the next poll does.
    let mut seen = Seen::default();
    source.poll(10, &mut seen).await.expect("no consumer error");
    revoked.append(&mut seen.1);
    assert_eq!(revoked, [0, 1]);

    drop(other);
    produce_both(&topic, "after");
    read_both(&mut source, &mut seen, "after").await;
}

/// Puts one message into each of the two partitions.
fn produce_both(topic: &str, payload: &str) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("a producer");
    for partition in [0, 1] {
        let record = BaseRecord::<(), str>::to(topic)
            .partition(partition)
            .payload(payload);
        producer.send(record).expect("the message is queued");
    }
    producer
        .flush(Duration::from_secs(30))
        .expect("the messages are delivered");
}

/// Polls until the message `payload` of both partitions has arrived.
async fn read_both(source: &mut KafkaSource, seen: &mut Seen, payload: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let arrived = |seen: &Seen, lane| {
        seen.0
            .iter()
            .any(|record| record.0 == lane && record.2 == payload)
    };
    while !(arrived(seen, 0) && arrived(seen, 1)) {
        assert!(Instant::now() < deadline, "timed out, got {:?}", seen.0);
        source.poll(10, seen).await.expect("no consumer error");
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
        let stand_by = tokio::time::timeout(
            Duration::from_millis(700),
            source.stand_by(&mut |_: &[u32]| {}),
        )
        .await;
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
