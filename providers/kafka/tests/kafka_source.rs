// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `KafkaSource` against a real broker. Run with `./dqdev it`.

use std::{
    env,
    num::NonZeroUsize,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dqstream_provider_kafka::{KafkaSource, KafkaSourceConfig, Security};
use dqstream_sdk::{Error, Flow, Record, RecordHandler, Source};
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
    fn record(&mut self, record: Record<'_>) -> Flow {
        let text = String::from_utf8(record.payload.unwrap_or_default().to_vec()).expect("UTF-8");
        self.0.push((record.lane, record.position, text));
        Flow::Continue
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

fn admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("an admin client")
}

fn admin_options() -> AdminOptions {
    AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)))
}

/// Creates a topic.
async fn create(topic: &str, partitions: i32) {
    let new = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    let created = admin().create_topics([&new], &admin_options()).await;
    assert!(created.expect("an answer").iter().all(Result::is_ok));
}

fn source(topic: &str, group: &str) -> KafkaSource {
    KafkaSource::new(KafkaSourceConfig {
        connection: brokers(),
        topic: topic.to_string(),
        group_id: group.to_string(),
        security: Security::default(),
    })
    .expect("a source")
}

/// Longer than a source takes to give up on a topic after first hearing that it is unknown.
const LONG_ENOUGH_TO_GIVE_UP: Duration = Duration::from_secs(60);

/// Polls until the source gives up, and returns what it says then.
async fn give_up(source: &mut KafkaSource, seen: &mut Seen) -> String {
    let deadline = Instant::now() + Duration::from_secs(200);
    loop {
        assert!(Instant::now() < deadline, "the source never gave up");
        match source.poll(10, seen).await {
            Ok(_) => {}
            Err(Error::Transient(_)) => tokio::time::sleep(Duration::from_millis(500)).await,
            Err(error) => return error.to_string(),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn gives_up_on_a_topic_that_is_deleted() {
    let topic = unique("it-deleted");
    create(&topic, 2).await;
    produce_both(&topic, "before");
    let mut source = source(&topic, &unique("it-group"));
    let mut seen = Seen::default();
    read_both(&mut source, &mut seen, "before").await;

    let deleted = admin().delete_topics(&[&topic], &admin_options()).await;
    assert!(deleted.expect("an answer").iter().all(Result::is_ok));

    let why = give_up(&mut source, &mut seen).await;
    assert!(why.contains(&format!("topic '{topic}' is gone")), "{why}");
}

/// The consumer reports a topic that was never there only once, also while standing by.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn gives_up_while_standing_by_on_a_topic_that_is_not_there() {
    let topic = unique("it-absent");
    let mut source = source(&topic, &unique("it-group"));
    let mut seen = Seen::default();
    // Joins the group; the answer about the topic may come now or while standing by.
    let _ = source.poll(10, &mut seen).await;

    let error = tokio::time::timeout(
        Duration::from_secs(90),
        source.stand_by(&mut |_: &[u32]| {}),
    )
    .await
    .expect("the source never gave up");

    let why = error.to_string();
    assert!(matches!(error, Error::Permanent(_)), "{why}");
    assert!(why.contains(&format!("topic '{topic}' is gone")), "{why}");
}

/// A topic that is created a little late is waited for, not given up.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn keeps_reading_a_topic_that_is_created_after_the_start() {
    let topic = unique("it-late");
    let mut source = source(&topic, &unique("it-group"));
    let mut seen = Seen::default();
    let start = Instant::now();
    let mut reported = false;
    while !reported {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "nothing reported"
        );
        reported = match source.poll(10, &mut seen).await {
            Ok(_) => false,
            Err(Error::Transient(_)) => true,
            Err(error) => panic!("{error}"),
        };
    }

    create(&topic, 1).await;
    produce(&topic, &["late"]);

    // Past the time the brokers are asked again, and until the record has arrived.
    let deadline = Instant::now() + Duration::from_secs(400);
    let waited = Instant::now() + LONG_ENOUGH_TO_GIVE_UP;
    while seen.0.is_empty() || Instant::now() < waited {
        assert!(Instant::now() < deadline, "the record never arrived");
        match source.poll(10, &mut seen).await {
            Ok(_) | Err(Error::Transient(_)) => {}
            Err(error) => panic!("{error}"),
        }
    }
    assert_eq!(seen.0, [(0, 0, "late".to_string())]);
}

/// A partition that was paused to stand by, and moved away meanwhile, must not stay paused.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn a_partition_taken_away_while_standing_by_is_read_again_when_it_comes_back() {
    let topic = unique("it-moved-stand-by");
    let group = unique("it-group");
    create(&topic, 2).await;

    let mut source = source(&topic, &group);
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

/// The lanes of the records that were read and whose lane was not taken away since. A lane that
/// comes back is read again in the same poll that reports its loss.
#[derive(Default)]
struct Held(Vec<u32>);

impl RecordHandler for Held {
    fn record(&mut self, record: Record<'_>) -> Flow {
        self.0.push(record.lane);
        Flow::Continue
    }

    fn revoked(&mut self, lanes: &[u32]) {
        self.0.retain(|lane| !lanes.contains(lane));
    }
}

/// Two sources of one group get a partition each, and between them every record.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka: run with ./dqdev it"]
async fn sources_that_share_a_topic_split_its_partitions() {
    let topic = unique("it-shared");
    create(&topic, 2).await;
    produce_both(&topic, "x");
    let group = unique("it-group");
    let two = NonZeroUsize::new(2).expect("not zero");
    let mut sources = [source(&topic, &group), source(&topic, &group)];
    for source in &mut sources {
        source.share(two).expect("a topic can be shared");
    }
    let [first, second] = &mut sources;
    let (mut one, mut other) = (Held::default(), Held::default());

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (a, b) = tokio::join!(first.poll(10, &mut one), second.poll(10, &mut other));
        a.expect("no error");
        b.expect("no error");
        let mut lanes = [&one.0[..], &other.0[..]];
        lanes.sort_unstable();
        if lanes == [[0], [1]] {
            break;
        }
        assert!(Instant::now() < deadline, "the lanes read: {lanes:?}");
    }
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
    source
        .commit(&[(0, 2)])
        .await
        .expect("the offset is committed");
}
