// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Publishes results to a Kafka topic, and returns only when the brokers have them.

use std::{
    fmt::Write as _,
    sync::Arc,
    time::{Duration, Instant},
};

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
use rdkafka::{
    ClientConfig, ClientContext,
    client::DefaultClientContext,
    error::KafkaError,
    producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer},
};
use serde::Deserialize;
use tokio::sync::watch;

use crate::{
    Security,
    absence::{Absence, ask},
    errors::classify,
    kafka::endpoint,
};

/// How long a result may wait to be delivered before the publish fails.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Most bytes of results queued before their delivery is awaited. It keeps a large batch from
/// filling the client's queue, and from having to arrive as a whole within [`DELIVERY_TIMEOUT`].
const GROUP_BYTES: usize = 4 * 1024 * 1024;

/// How far apart two refusals have to be reported before the pipeline stops. One alone can come
/// from a broker that is restarting, or from a password that is being changed.
const REFUSED_FOR: Duration = Duration::from_secs(5);

/// A refusal reported this long after the one before starts over. `librdkafka` reports a failure
/// that goes on about every 30 seconds.
const REFUSAL_EXPIRES: Duration = Duration::from_secs(90);

/// Whether a message has to start a new group. A group takes messages up to a limit of bytes in
/// all, and a message larger than that is a group of its own.
///
/// # Arguments
///
/// * `queued` - the bytes of keys and bodies in the group so far.
/// * `size` - the bytes of the key and the body of the message.
/// * `limit` - the most bytes of one group.
fn starts_group(queued: usize, size: usize, limit: usize) -> bool {
    queued > 0 && queued + size > limit
}

/// Writes a result as the message to send, into buffers that the next result reuses.
///
/// # Arguments
///
/// * `result` - what to write.
/// * `key` - receives `pipeline/lane`, so that the results of a lane stay in order.
/// * `body` - receives the result as JSON.
///
/// # Errors
///
/// Returns [`Error::Permanent`] if the result cannot be written.
fn write_message(result: &CheckResult, key: &mut String, body: &mut Vec<u8>) -> Result<(), Error> {
    let unwritable = |reason: &dyn std::fmt::Display| {
        Error::Permanent(format!("cannot write a result: {reason}"))
    };
    key.clear();
    write!(key, "{}/{}", result.pipeline, result.window.lane).map_err(|e| unwritable(&e))?;
    body.clear();
    serde_json::to_writer(&mut *body, result).map_err(|e| unwritable(&e))
}

/// Whether an error that the client reports on its own, outside of any message, means that the
/// brokers will not let it in.
///
/// # Arguments
///
/// * `error` - what the Kafka client reported.
/// * `reason` - the text that came with it.
fn is_refusal(error: &KafkaError, reason: &str) -> bool {
    // `librdkafka` calls it a failed authentication when the connection breaks while the SASL
    // mechanism is agreed on, and names the local error.
    !reason.contains("mechanism handshake failed: Local: ")
        && matches!(classify("", error), Error::Permanent(_))
}

/// What the brokers refused a client with since it last got through.
#[derive(Debug, Clone)]
pub(crate) struct Refused {
    /// When the first of these refusals was reported.
    first: Instant,
    /// When the latest one was.
    latest: Instant,
    /// What the latest one said.
    why: String,
}

impl Refused {
    /// Whether the refusals go on, and are not a broker that is restarting.
    fn persists(&self) -> bool {
        self.latest.duration_since(self.first) >= REFUSED_FOR
    }
}

/// The refusals of one client, and the context of the producer. A failed authentication of the
/// producer is reported only here: the messages waiting to be sent just time out.
#[derive(Debug, Clone)]
pub(crate) struct Refusals(Arc<watch::Sender<Option<Refused>>>);

impl Refusals {
    /// Nothing refused yet.
    pub(crate) fn new() -> Self {
        Self(Arc::new(watch::Sender::new(None)))
    }

    /// Takes note of a refusal, and says whether they go on: this one came [`REFUSED_FOR`] or
    /// more after the first.
    ///
    /// # Arguments
    ///
    /// * `why` - what the client said.
    /// * `now` - when it said so.
    pub(crate) fn record(&self, why: String, now: Instant) -> bool {
        self.0.send_modify(|refused| {
            let first = match refused {
                Some(before) if now.duration_since(before.latest) < REFUSAL_EXPIRES => before.first,
                _ => now,
            };
            *refused = Some(Refused {
                first,
                latest: now,
                why,
            });
        });
        self.0.borrow().as_ref().is_some_and(Refused::persists)
    }

    /// Waits until the brokers keep refusing the producer, and says why: a refusal is reported
    /// at or after `since`, [`REFUSED_FOR`] or more after the first one.
    ///
    /// # Arguments
    ///
    /// * `since` - when the attempt to publish began; nothing reported before it is enough.
    async fn persisting(&self, since: Instant) -> String {
        let mut reported = self.0.subscribe();
        let persisting = |refused: &Option<Refused>| {
            refused
                .as_ref()
                .is_some_and(|refused| refused.latest >= since && refused.persists())
        };
        let refused = reported.wait_for(persisting).await.ok();
        match refused.and_then(|refused| refused.clone()) {
            Some(refused) => refused.why,
            // The sender lives in `self`, so the channel cannot close.
            None => std::future::pending().await,
        }
    }

    /// Forgets the refusals.
    fn clear(&self) {
        self.0.send_replace(None);
    }
}

impl ClientContext for Refusals {
    fn error(&self, error: KafkaError, reason: &str) {
        if is_refusal(&error, reason) {
            self.record(format!("{error}: {reason}"), Instant::now());
        }
        // Logged as it would be without this.
        DefaultClientContext.error(error, reason);
    }
}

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
    producer: FutureProducer<Refusals>,
    /// What the producer's context was told.
    refusals: Refusals,
    /// The last publish did not get everything delivered, so the next one is a retry of it.
    failing: bool,
    /// Whether the brokers have said that they do not know the topic.
    absence: Absence,
    /// Topic the results go to.
    topic: String,
    /// Which topic of which brokers that is, see [`endpoint`].
    endpoint: String,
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
        Self::with_client(ClientConfig::new(), config)
    }

    /// Creates the producer on top of settings of `librdkafka` that are already made.
    ///
    /// # Arguments
    ///
    /// * `client` - settings to add to; the sink's own take precedence.
    /// * `config` - brokers and result topic.
    ///
    /// # Errors
    ///
    /// As [`KafkaOutput::new`].
    fn with_client(mut client: ClientConfig, config: KafkaOutputConfig) -> Result<Self, Error> {
        config.security.apply(&mut client)?;
        let refusals = Refusals::new();
        let producer: FutureProducer<Refusals> = client
            .set("bootstrap.servers", &config.connection)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            // Every publish waits for all its receipts, so lingering only adds latency.
            .set("linger.ms", "0")
            .set(
                "message.timeout.ms",
                DELIVERY_TIMEOUT.as_millis().to_string(),
            )
            .create_with_context(refusals.clone())
            .map_err(|e| Error::Permanent(format!("Failed to create Kafka producer: {e}")))?;
        Ok(Self {
            producer,
            refusals,
            failing: false,
            absence: Absence::default(),
            endpoint: endpoint(&config.connection, &config.topic),
            topic: config.topic,
        })
    }

    /// An error of publishing, saying whether it may pass. One about an unknown topic is also
    /// noted, for [`KafkaOutput::check_topic`].
    ///
    /// # Arguments
    ///
    /// * `error` - what the Kafka client reported.
    fn failed(&self, error: &KafkaError) -> Error {
        self.absence.note(error);
        classify(&format!("cannot publish to topic '{}'", self.topic), error)
    }

    /// Asks the brokers whether the topic is still there, if there is a doubt and it is time.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the topic is gone.
    async fn check_topic(&self) -> Result<(), Error> {
        let producer = self.producer.clone();
        let topic = self.topic.clone();
        self.absence
            .settle(&self.topic, move || ask(producer.client(), &topic))
            .await
    }

    /// Writes the results as messages and queues them, a group of messages at a time, waiting for
    /// every receipt of a group before it queues the next.
    ///
    /// # Arguments
    ///
    /// * `results` - sent in this order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if a result cannot be written, [`Error::Transient`] or
    /// [`Error::Permanent`] if a message could not be queued or was not delivered, and
    /// [`Error::Permanent`] without waiting for the receipts if the brokers keep refusing the
    /// producer.
    async fn send(&self, results: &[CheckResult]) -> Result<(), Error> {
        // The client copies the key and the body when it queues a message, so one buffer of each
        // serves every result.
        let mut key = String::new();
        let mut body = Vec::new();
        let mut pending = Vec::with_capacity(results.len());
        let mut queued = 0;
        let mut since = Instant::now();
        // One group after the other, so the order also holds between them. Nothing tells the
        // output about a shutdown or a lost lane while this runs, so neither is looked at
        // between groups; the documentation of the sink says so.
        for result in results {
            write_message(result, &mut key, &mut body)?;
            let size = key.len() + body.len();
            if starts_group(queued, size, GROUP_BYTES) {
                self.delivered(&mut pending, since).await?;
                queued = 0;
                since = Instant::now();
            }
            let record = FutureRecord::to(&self.topic).key(&key).payload(&body);
            // Fails at once for a topic the client has given up on: then there is no receipt.
            let delivery = self
                .producer
                .send_result(record)
                .map_err(|(e, _)| self.failed(&e))?;
            pending.push(delivery);
            queued += size;
        }
        if pending.is_empty() {
            return Ok(());
        }
        self.delivered(&mut pending, since).await
    }

    /// Waits for the receipt of every message that was queued, so that they have all arrived.
    ///
    /// # Arguments
    ///
    /// * `pending` - the receipts, in the order of the messages; empty afterwards.
    /// * `since` - when the first of the messages began to be queued; a refusal reported before
    ///   it says nothing about them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] or [`Error::Permanent`] if a message was not delivered, and
    /// [`Error::Permanent`] without waiting for the other receipts if the brokers keep refusing
    /// the producer.
    async fn delivered(
        &self,
        pending: &mut Vec<DeliveryFuture>,
        since: Instant,
    ) -> Result<(), Error> {
        let mut refused = std::pin::pin!(self.refusals.persisting(since));
        for delivery in pending.drain(..) {
            let receipt = tokio::select! {
                biased;

                receipt = delivery => receipt,
                why = &mut refused => {
                    return Err(Error::Permanent(format!(
                        "cannot publish to topic '{}': {why}",
                        self.topic
                    )));
                }
            };
            receipt
                .map_err(|_| Error::Transient("the Kafka producer stopped".into()))?
                .map_err(|(e, _)| self.failed(&e))?;
        }
        self.refusals.clear();
        self.absence.clear();
        Ok(())
    }
}

impl Output for KafkaOutput {
    fn writes_to(&self) -> Option<String> {
        Some(self.endpoint.clone())
    }

    fn memory_bound(&self) -> Option<usize> {
        // The client holds a copy of the messages of one group until they are acknowledged.
        Some(GROUP_BYTES)
    }

    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            // Refusals from before say nothing about this publish, unless it is a retry.
            if !self.failing {
                self.refusals.clear();
            }
            self.failing = true;
            if let Err(error) = self.send(results).await {
                if matches!(error, Error::Transient(_)) {
                    self.check_topic().await?;
                }
                return Err(error);
            }
            self.failing = false;
            Ok(())
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        task::Poll,
        time::{Duration, Instant},
    };

    use dqstream_sdk::{CheckResult, Output};
    use rdkafka::{
        ClientConfig, ClientContext, Message as _, Offset, TopicPartitionList,
        consumer::{BaseConsumer, Consumer},
        error::KafkaError,
        mocking::MockCluster,
        producer::{DefaultProducerContext, FutureRecord},
        types::{RDKafkaErrorCode as Code, RDKafkaRespErr},
    };

    use super::{
        GROUP_BYTES, KafkaOutput, KafkaOutputConfig, REFUSAL_EXPIRES, REFUSED_FOR, Refusals,
        is_refusal, starts_group,
    };
    use crate::Security;

    /// A broker that runs inside the test, with the topic `results`.
    fn broker() -> MockCluster<'static, DefaultProducerContext> {
        let cluster = MockCluster::new(1).expect("a mock broker");
        cluster.create_topic("results", 1, 1).expect("a topic");
        cluster
    }

    /// A sink that writes to the topic `results` of `cluster`.
    fn output(
        cluster: &MockCluster<'_, DefaultProducerContext>,
        client: ClientConfig,
    ) -> KafkaOutput {
        let config = KafkaOutputConfig {
            connection: cluster.bootstrap_servers(),
            topic: "results".into(),
            security: Security::default(),
        };
        KafkaOutput::with_client(client, config).expect("a producer")
    }

    /// Records two refusals far enough apart to stop a publish, both before now.
    fn refused_earlier(refusals: &Refusals) {
        let now = Instant::now();
        let ago = |duration| {
            now.checked_sub(duration)
                .expect("the clock has run that long")
        };
        refusals.record("one broker".into(), ago(REFUSED_FOR * 2));
        refusals.record("one broker".into(), ago(Duration::from_millis(1)));
    }

    pub(crate) fn result() -> CheckResult {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "id": "id",
            "pipeline": "orders",
            "window": {
                "stream": "orders", "lane": 0, "first_position": "0", "last_position": "0",
                "record_count": 1, "start_time": null, "end_time": null,
                "close_reason": "count"
            },
            "target": "amount",
            "check": { "name": "null_ratio", "kind": "null_ratio" },
            "status": "passed",
            "severity": "info",
            "observed": null,
            "threshold": null,
            "records": { "evaluated": 1, "malformed": 0 },
            "message": "within limits"
        }))
        .expect("a result")
    }

    /// A result of a check that failed, as the engine writes it: with violations that carry
    /// their values, an alert and the counts of its extraction.
    ///
    /// # Arguments
    ///
    /// * `number` - makes it differ from the others: its id, lane and values.
    /// * `records` - how many records its violations name.
    fn failed(number: u32, records: u32) -> CheckResult {
        let violations: Vec<_> = (0..records)
            .map(|index| {
                serde_json::json!({
                    "position": (2000 + index * 7).to_string(),
                    "value": format!("customer {number} of order {index}"),
                })
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "id": format!("{number:064x}"),
            "pipeline": "orders-quality",
            "window": {
                "stream": "orders", "lane": number % 12, "first_position": "2000",
                "last_position": "2999", "record_count": 1000,
                "start_time": "2026-12-17T10:01:12Z", "end_time": "2026-12-17T10:02:30Z",
                "close_reason": "count"
            },
            "target": "amount",
            "check": { "name": "null_ratio", "kind": "null_ratio" },
            "status": "failed",
            "severity": "warning",
            "observed": 0.12,
            "threshold": 0.05,
            "records": { "evaluated": 975, "malformed": 25 },
            "violations": { "count": 117, "records": violations },
            "alert": { "consecutive_failures": 3, "firing": true },
            "message": "null ratio 0.12 is above 0.05",
            "details": { "extraction": { "composite": 0, "missing": 25, "null": 12 } }
        }))
        .expect("a result")
    }

    /// The key and the body of the first `count` messages of the topic `results`, in the order
    /// they were written.
    fn written(
        cluster: &MockCluster<'_, DefaultProducerContext>,
        count: usize,
    ) -> Vec<(String, String)> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "reader")
            .create()
            .expect("a consumer");
        let mut from = TopicPartitionList::new();
        from.add_partition_offset("results", 0, Offset::Beginning)
            .expect("a partition");
        consumer.assign(&from).expect("assigned");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut messages = Vec::new();
        while messages.len() < count {
            assert!(
                Instant::now() < deadline,
                "read {} of {count}",
                messages.len()
            );
            if let Some(message) = consumer.poll(Duration::from_millis(100)) {
                let message = message.expect("a message");
                let text = |bytes: Option<&[u8]>| {
                    String::from_utf8(bytes.expect("present").to_vec()).expect("UTF-8")
                };
                messages.push((text(message.key()), text(message.payload())));
            }
        }
        messages
    }

    /// Pins the bytes of the messages: one JSON object per result, in the field order of the
    /// contract, under the key `pipeline/lane`.
    #[tokio::test(flavor = "multi_thread")]
    async fn writes_each_result_as_json_under_the_key_of_its_pipeline_and_lane() {
        let cluster = broker();
        let mut output = output(&cluster, ClientConfig::new());
        let mut violating = failed(7, 4);
        if let Some(violations) = violating.violations.as_mut() {
            violations.records[1].value = None;
            violations.records[2].truncated = true;
            violations.records[3].value = Some(serde_json::Value::Null);
        }

        output
            .publish(&[result(), violating, result()])
            .await
            .expect("published");

        let plain = concat!(
            r#"{"schema_version":1,"id":"id","pipeline":"orders","window":{"stream":"orders","#,
            r#""lane":0,"first_position":"0","last_position":"0","record_count":1,"#,
            r#""start_time":null,"end_time":null,"close_reason":"count"},"target":"amount","#,
            r#""check":{"name":"null_ratio","kind":"null_ratio"},"status":"passed","#,
            r#""severity":"info","observed":null,"threshold":null,"#,
            r#""records":{"evaluated":1,"malformed":0},"message":"within limits"}"#,
        );
        let with_violations = concat!(
            r#"{"schema_version":1,"#,
            r#""id":"0000000000000000000000000000000000000000000000000000000000000007","#,
            r#""pipeline":"orders-quality","window":{"stream":"orders","lane":7,"#,
            r#""first_position":"2000","last_position":"2999","record_count":1000,"#,
            r#""start_time":"2026-12-17T10:01:12Z","end_time":"2026-12-17T10:02:30Z","#,
            r#""close_reason":"count"},"target":"amount","#,
            r#""check":{"name":"null_ratio","kind":"null_ratio"},"status":"failed","#,
            r#""severity":"warning","observed":0.12,"threshold":0.05,"#,
            r#""records":{"evaluated":975,"malformed":25},"#,
            r#""violations":{"count":117,"records":[{"position":"2000","#,
            r#""value":"customer 7 of order 0"},{"position":"2007"},{"position":"2014","#,
            r#""value":"customer 7 of order 2","truncated":true},{"position":"2021","value":null}]},"#,
            r#""alert":{"consecutive_failures":3,"firing":true},"message":"null ratio 0.12 is "#,
            r#"above 0.05","details":{"extraction":{"composite":0,"missing":25,"null":12}}}"#,
        );
        let expected = [
            ("orders/0", plain),
            ("orders-quality/7", with_violations),
            ("orders/0", plain),
        ];
        let written = written(&cluster, expected.len());
        for (index, ((key, body), (want_key, want_body))) in
            written.iter().zip(expected).enumerate()
        {
            assert_eq!(key, want_key, "key of message {index}");
            assert_eq!(body, want_body, "body of message {index}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_of_more_than_one_group_arrives_whole_and_in_order() {
        let cluster = broker();
        let mut output = output(&cluster, ClientConfig::new());
        // About 7 KB each, so that together they are more than the 4 MiB of a group.
        let batch: Vec<CheckResult> = (0..700).map(|number| failed(number, 100)).collect();
        let bodies: Vec<String> = batch
            .iter()
            .map(|result| serde_json::to_string(result).expect("JSON"))
            .collect();
        assert!(bodies.iter().map(String::len).sum::<usize>() > GROUP_BYTES);

        output.publish(&batch).await.expect("published");

        for (number, ((key, body), (result, want_body))) in written(&cluster, batch.len())
            .iter()
            .zip(batch.iter().zip(&bodies))
            .enumerate()
        {
            assert_eq!(*key, format!("orders-quality/{}", result.window.lane));
            assert_eq!(body, want_body, "body of message {number}");
        }
        assert!(!output.failing);
    }

    /// A refusal that was reported before the attempt, while the brokers are fine now.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refusal_from_before_does_not_stop_a_publish_that_works() {
        let cluster = broker();
        let mut output = output(&cluster, ClientConfig::new());

        // Before a publish of its own.
        refused_earlier(&output.refusals);
        output.publish(&[result()]).await.expect("published");

        // And before a retry of one that failed.
        output.failing = true;
        refused_earlier(&output.refusals);
        output.publish(&[result()]).await.expect("published");
        assert!(!output.failing);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_topic_the_client_has_given_up_on_is_doubted_without_a_receipt() {
        let cluster = broker();
        cluster
            .topic_error(
                "results",
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            )
            .expect("set");
        let mut client = ClientConfig::new();
        client.set("topic.metadata.propagation.max.ms", "0");
        let output = output(&cluster, client);
        let results = [result()];
        output.send(&results).await.expect_err("no such topic");
        // Until the client has learned that the topic is not there, which it does in its own
        // time: it queues the message and a receipt will come.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let record = FutureRecord::to("results").key("k").payload("v");
            if output.producer.send_result(record).is_err() {
                break;
            }
            assert!(Instant::now() < deadline, "the client never gave up");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        output.absence.clear();

        output.send(&results).await.expect_err("no such topic");

        assert!(output.absence.is_doubted());
    }

    /// The body lengths of each group that messages with a key of one byte and bodies of these
    /// lengths are sent in.
    fn grouped(bodies: &[usize], limit: usize) -> Vec<Vec<usize>> {
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut queued = 0;
        for &length in bodies {
            let size = length + 1;
            if groups.is_empty() || starts_group(queued, size, limit) {
                groups.push(Vec::new());
                queued = 0;
            }
            if let Some(group) = groups.last_mut() {
                group.push(length);
            }
            queued += size;
        }
        groups
    }

    #[test]
    fn fills_each_group_up_to_the_limit_and_keeps_the_order() {
        // With their keys the first two are 10 bytes, exactly the limit.
        assert_eq!(
            grouped(&[3, 5, 4, 1, 6], 10),
            [vec![3, 5], vec![4, 1], vec![6]]
        );
    }

    #[test]
    fn a_message_beyond_the_limit_goes_alone() {
        assert_eq!(
            grouped(&[20, 2, 20, 20], 10),
            [vec![20], vec![2], vec![20], vec![20]]
        );
    }

    #[test]
    fn a_refused_authentication_is_told_apart_from_a_broker_that_is_away() {
        let refusal = |code, reason| is_refusal(&KafkaError::Global(code), reason);
        assert!(refusal(
            Code::Authentication,
            "sasl_ssl://b:9093/1: SASL authentication error: Authentication failed"
        ));
        assert!(refusal(
            Code::Authentication,
            "SASL GSSAPI mechanism handshake failed: Broker: Unsupported SASL mechanism"
        ));
        // Retrying helps with these.
        assert!(!refusal(
            Code::Authentication,
            "SASL PLAIN mechanism handshake failed: Local: Broker transport failure"
        ));
        assert!(!refusal(Code::BrokerTransportFailure, "Connection refused"));
        assert!(!refusal(Code::AllBrokersDown, "1/1 brokers are down"));
    }

    /// Whether the refusals are enough to stop an attempt that began at `since`.
    async fn stops(refusals: &Refusals, since: Instant) -> bool {
        tokio::time::timeout(Duration::from_millis(10), refusals.persisting(since))
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn only_refusals_that_go_on_stop_a_publish() {
        let refusals = Refusals::new();
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);

        refusals.record("once".into(), after(1));
        assert!(!stops(&refusals, start).await, "one alone");
        refusals.record("at once again".into(), after(2));
        assert!(!stops(&refusals, start).await, "not apart");

        refusals.record("still".into(), after(1) + REFUSED_FOR);
        assert!(stops(&refusals, start).await);
        assert!(!stops(&refusals, after(60)).await, "nothing new since");

        refusals.clear();
        assert!(!stops(&refusals, start).await, "forgotten");
    }

    #[tokio::test]
    async fn a_refusal_long_after_the_last_one_starts_over() {
        let refusals = Refusals::new();
        let start = Instant::now();

        refusals.record("then".into(), start);
        refusals.record("much later".into(), start + REFUSAL_EXPIRES);

        assert!(!stops(&refusals, start).await);
    }

    #[tokio::test]
    async fn keeps_what_the_client_reports_as_a_refusal() {
        let refusals = Refusals::new();
        let since = Instant::now();

        refusals.error(KafkaError::Global(Code::BrokerTransportFailure), "refused");
        assert!(refusals.0.borrow().is_none());
        refusals.error(KafkaError::Global(Code::Authentication), "wrong password");

        let refused = refusals.0.borrow().clone().expect("kept");
        assert!(refused.why.contains("wrong password"), "{}", refused.why);
        assert!(refused.latest >= since);
    }

    #[test]
    fn nothing_makes_no_group() {
        assert_eq!(grouped(&[], 10), [] as [Vec<usize>; 0]);
    }

    /// Publishes `batch` and says how long it took until the messages were queued and the task
    /// first had to wait, and until every receipt was in.
    async fn timed(output: &mut KafkaOutput, batch: &[CheckResult]) -> (Duration, Duration) {
        let started = Instant::now();
        let mut publishing = output.publish(batch);
        let first = std::future::poll_fn(|cx| Poll::Ready(publishing.as_mut().poll(cx))).await;
        let queued = started.elapsed();
        if first.is_pending() {
            publishing.await.expect("published");
        }
        (queued, started.elapsed())
    }

    /// What it costs to publish a batch of results to a broker that runs in the same process:
    /// the time until the messages are queued and the task first has to wait for the broker, and
    /// the time until every receipt is in. Run it with
    /// `cargo test --release -p dqstream_provider_kafka --lib -- --ignored publish_speed --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a measurement, not a test"]
    async fn publish_speed() {
        const RESULTS: u32 = 100;
        const PUBLISHES: u32 = 200;
        const RUNS: usize = 7;
        let cluster = broker();
        let mut output = output(&cluster, ClientConfig::new());
        let batch: Vec<CheckResult> = (0..RESULTS).map(|number| failed(number, 10)).collect();
        let bytes: usize = batch
            .iter()
            .map(|result| serde_json::to_vec(result).expect("JSON").len())
            .sum();

        for _ in 0..PUBLISHES {
            timed(&mut output, &batch).await;
        }
        let mut queueing = Vec::new();
        let mut delivering = Vec::new();
        for _ in 0..RUNS {
            let (mut queued, mut delivered) = (Duration::ZERO, Duration::ZERO);
            for _ in 0..PUBLISHES {
                let (first, all) = timed(&mut output, &batch).await;
                queued += first;
                delivered += all;
            }
            queueing.push(queued / PUBLISHES);
            delivering.push(delivered / PUBLISHES);
        }
        let median = |mut times: Vec<Duration>| {
            times.sort();
            format!(
                "{:?} (fastest {:?}, slowest {:?})",
                times[RUNS / 2],
                times[0],
                times[RUNS - 1]
            )
        };
        println!(
            "{RESULTS} results, {bytes} bytes, per publish, median of {RUNS} runs of {PUBLISHES}: \
             queued {}, delivered {}",
            median(queueing),
            median(delivering)
        );
    }
}
