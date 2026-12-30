// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The Kafka source and sink against the conformance kit of the SDK, on a broker that runs
//! inside the test.

use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use dqstream_sdk::{
    BoxFuture, CheckResult, Error, Output, Source,
    conformance::{self, ErrorClass, OutputFixture, SourceFixture, Unusable, check_output},
};
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{Consumer, ConsumerContext as _, Rebalance, StreamConsumer},
    mocking::MockCluster,
    producer::{BaseProducer, BaseRecord, DefaultProducerContext, Producer},
    types::{RDKafkaApiKey, RDKafkaRespErr},
};

use crate::{
    KafkaOutput, KafkaOutputConfig, KafkaSource, KafkaSourceConfig, Protocol, Security,
    rebalance::Rebalances,
};

/// How long reading back results may take.
const WAIT: Duration = Duration::from_secs(60);

/// A topic of two partitions, with three records in the first and two in the second.
struct Topic {
    /// The broker.
    cluster: MockCluster<'static, DefaultProducerContext>,
    /// The consumer of the source opened last, to take partitions away from it.
    last: Mutex<Option<Arc<StreamConsumer<Rebalances>>>>,
}

impl Topic {
    fn new() -> Self {
        let cluster = MockCluster::new(1).expect("a mock broker");
        cluster.create_topic("t", 2, 1).expect("a topic");
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .expect("a producer");
        for partition in [0, 0, 0, 1, 1] {
            producer
                .send(
                    BaseRecord::<(), str>::to("t")
                        .partition(partition)
                        .payload("{}"),
                )
                .expect("queued");
        }
        producer.flush(Duration::from_secs(30)).expect("delivered");
        Self {
            cluster,
            last: Mutex::new(None),
        }
    }

    fn config(&self, topic: &str, group: &str, security: Security) -> KafkaSourceConfig {
        KafkaSourceConfig {
            connection: self.cluster.bootstrap_servers(),
            topic: topic.to_string(),
            group_id: group.to_string(),
            security,
        }
    }

    fn broken(config: KafkaSourceConfig, expected: ErrorClass) -> Unusable<Box<dyn Source>> {
        Unusable {
            expected,
            opened: KafkaSource::new(config).map(|source| Box::new(source) as Box<dyn Source>),
        }
    }
}

impl SourceFixture for Topic {
    fn open(&self) -> Result<Box<dyn Source>, Error> {
        let source = KafkaSource::new(self.config("t", "conformance", Security::default()))?;
        *self.last.lock().expect("no poisoned lock") = Some(source.consumer());
        Ok(Box::new(source))
    }

    /// Tells the consumer what a rebalance would, so that the loss is not reported yet.
    fn take_away(&self, lane: u32) -> bool {
        let last = self.last.lock().expect("no poisoned lock");
        let consumer = last.as_ref().expect("a source was opened");
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition("t", i32::try_from(lane).expect("a partition"));
        consumer
            .context()
            .pre_rebalance(&Rebalance::Revoke(&partitions));
        true
    }

    fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
        vec![(0, vec![0, 1, 2]), (1, vec![0, 1])]
    }

    /// What is refused when the source is built, and a group that the broker refuses. A transient
    /// error is covered by the tests of `errors::classify` and by `tests/kafka_source.rs`.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Source>>> {
        let sasl_without_a_user = Security {
            protocol: Protocol::SaslPlaintext,
            ..Security::default()
        };
        // The next request to join a group is refused. A transient error cannot be had from the
        // mock broker: the client library hides what it tries again by itself.
        self.cluster.request_errors(
            RDKafkaApiKey::JoinGroup,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
        );
        vec![
            Self::broken(
                self.config("^pattern", "pattern", Security::default()),
                ErrorClass::Config,
            ),
            Self::broken(
                self.config("t", "sasl", sasl_without_a_user),
                ErrorClass::Config,
            ),
            Self::broken(
                self.config("t", "not-allowed", Security::default()),
                ErrorClass::Permanent,
            ),
        ]
    }
}

// One test for each check rather than `check_source`, so that they run side by side: every
// source waits for its consumer group, which takes seconds.

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_hands_over_each_record_once() {
    conformance::source_hands_over_each_record_once(&Topic::new()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_replays_what_is_not_committed() {
    conformance::source_replays_what_is_not_committed(&Topic::new()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_continues_after_a_commit() {
    conformance::source_continues_after_a_commit(&Topic::new()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_keeps_a_record_that_is_not_taken() {
    conformance::source_keeps_a_record_that_is_not_taken(&Topic::new()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_commits_nothing_of_a_lost_lane() {
    conformance::source_commits_nothing_of_a_lost_lane(&Topic::new()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_shares_its_stream() {
    let topic = Topic::new();
    topic
        .open()
        .expect("a source")
        .share(NonZeroUsize::MIN)
        .expect("a topic can be shared");
    conformance::source_shares_its_stream_or_refuses(&topic).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_source_reports_errors_by_class() {
    conformance::source_reports_errors_by_class(&Topic::new()).await;
}

/// A topic that the sink writes to, and a consumer that reads it back.
struct Results {
    /// The broker.
    cluster: MockCluster<'static, DefaultProducerContext>,
}

impl Results {
    fn new() -> Self {
        let cluster = MockCluster::new(1).expect("a mock broker");
        cluster.create_topic("results", 1, 1).expect("a topic");
        Self { cluster }
    }
}

impl OutputFixture for Results {
    fn open(&self) -> Result<Box<dyn Output>, Error> {
        let output = KafkaOutput::new(KafkaOutputConfig {
            connection: self.cluster.bootstrap_servers(),
            topic: "results".to_string(),
            security: Security::default(),
        })?;
        Ok(Box::new(output))
    }

    fn stored(&self, at_least: usize) -> BoxFuture<'_, Vec<CheckResult>> {
        // The mock cluster cannot be shared between threads, so only its address goes in.
        let brokers = self.cluster.bootstrap_servers();
        Box::pin(async move {
            // Reads the partition from its start, without a group.
            let consumer: StreamConsumer = ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .set("group.id", "reader")
                .create()
                .expect("a consumer");
            let mut start = TopicPartitionList::new();
            start
                .add_partition_offset("results", 0, Offset::Beginning)
                .expect("a partition");
            consumer.assign(&start).expect("assigned");

            // To the end of the partition, so that a repeat is read back too, and no less than
            // what the caller expects.
            let (_, end) = consumer
                .fetch_watermarks("results", 0, WAIT)
                .expect("the watermarks");
            let end = usize::try_from(end).expect("a count");

            let deadline = Instant::now() + WAIT;
            let mut read = Vec::new();
            while read.len() < at_least.max(end) {
                let left = deadline.saturating_duration_since(Instant::now());
                let message = tokio::time::timeout(left, consumer.recv())
                    .await
                    .unwrap_or_else(|_| {
                        panic!(
                            "{} of {at_least} results arrived within {WAIT:?}",
                            read.len()
                        )
                    })
                    .expect("a message");
                let payload = message.payload().expect("a payload");
                read.push(serde_json::from_slice(payload).expect("a result"));
            }
            read
        })
    }

    /// Only what is refused when the sink is built, for the reason given at the source.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Output>>> {
        let sasl_without_a_user = Security {
            protocol: Protocol::SaslPlaintext,
            ..Security::default()
        };
        let refused = KafkaOutput::new(KafkaOutputConfig {
            connection: self.cluster.bootstrap_servers(),
            topic: "results".to_string(),
            security: sasl_without_a_user,
        });
        vec![Unusable {
            expected: ErrorClass::Config,
            opened: refused.map(|output| Box::new(output) as Box<dyn Output>),
        }]
    }
}

/// The kit allows an output to store a repeat or not; Kafka's does, and this sees that the
/// second publish stored something.
#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_sink_stores_a_repeat() {
    let results = Results::new();
    let mut output = results.open().expect("an output");
    let published: Vec<CheckResult> = vec![crate::output::tests::result()];
    output.publish(&published).await.expect("published");
    output.publish(&published).await.expect("published again");

    assert_eq!(results.stored(1).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_kafka_sink_passes_the_conformance_kit() {
    check_output(Results::new).await;
}
