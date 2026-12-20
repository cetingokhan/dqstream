// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Publishes results to a Kafka topic, and returns only when the brokers have them.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
use rdkafka::{
    ClientConfig, ClientContext,
    client::DefaultClientContext,
    error::KafkaError,
    producer::{FutureProducer, FutureRecord, Producer},
};
use serde::Deserialize;
use tokio::sync::watch;

use crate::{
    Security,
    absence::{Absence, ask},
    errors::classify,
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

/// A result ready to be sent: its key and its body.
type Message = (String, Vec<u8>);

/// The messages in runs of at most `limit` bytes of keys and bodies, in their order. A message
/// larger than that is a run of its own.
///
/// # Arguments
///
/// * `rest` - all the messages.
/// * `limit` - the most bytes of one run.
fn groups(mut rest: &[Message], limit: usize) -> impl Iterator<Item = &[Message]> {
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let mut bytes = 0;
        let fitting = rest
            .iter()
            .take_while(|(key, body)| {
                bytes += key.len() + body.len();
                bytes <= limit
            })
            .count();
        let (group, after) = rest.split_at(fitting.max(1));
        rest = after;
        Some(group)
    })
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

/// What the producer was refused with since a result was last delivered.
#[derive(Debug, Clone)]
struct Refused {
    /// When the first of these refusals was reported.
    first: Instant,
    /// When the latest one was.
    latest: Instant,
    /// What the latest one said.
    why: String,
}

/// The context of the producer. A failed authentication is reported only here: the messages
/// waiting to be sent just time out.
#[derive(Debug, Clone)]
struct Refusals(Arc<watch::Sender<Option<Refused>>>);

impl Refusals {
    /// Nothing refused yet.
    fn new() -> Self {
        Self(Arc::new(watch::Sender::new(None)))
    }

    /// Takes note of a refusal.
    ///
    /// # Arguments
    ///
    /// * `why` - what the client said.
    /// * `now` - when it said so.
    fn record(&self, why: String, now: Instant) {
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
            refused.as_ref().is_some_and(|refused| {
                refused.latest >= since
                    && refused.latest.duration_since(refused.first) >= REFUSED_FOR
            })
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

    /// Queues the messages together, so that they travel together, then waits for every receipt.
    ///
    /// # Arguments
    ///
    /// * `group` - sent in this order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] or [`Error::Permanent`] if a message could not be queued or
    /// was not delivered, and [`Error::Permanent`] without waiting for the receipts if the
    /// brokers keep refusing the producer.
    async fn send(&self, group: &[Message]) -> Result<(), Error> {
        let since = Instant::now();
        let mut pending = Vec::with_capacity(group.len());
        for (key, body) in group {
            let record = FutureRecord::to(&self.topic).key(key).payload(body);
            // Fails at once for a topic the client has given up on: then there is no receipt.
            let delivery = self
                .producer
                .send_result(record)
                .map_err(|(e, _)| self.failed(&e))?;
            pending.push(delivery);
        }
        let mut refused = std::pin::pin!(self.refusals.persisting(since));
        for delivery in pending {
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
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let messages = results
                .iter()
                .map(|result| {
                    let body = serde_json::to_vec(result)
                        .map_err(|e| Error::Permanent(format!("cannot write a result: {e}")))?;
                    // Results of one lane stay in order.
                    let key = format!("{}/{}", result.pipeline, result.window.lane);
                    Ok((key, body))
                })
                .collect::<Result<Vec<Message>, Error>>()?;
            // Refusals from before say nothing about this publish, unless it is a retry.
            if !self.failing {
                self.refusals.clear();
            }
            self.failing = true;
            // One group after the other, so the order also holds between them. Nothing tells the
            // output about a shutdown or a lost lane while this runs, so neither is looked at
            // between groups; the documentation of the sink says so.
            for group in groups(&messages, GROUP_BYTES) {
                if let Err(error) = self.send(group).await {
                    if matches!(error, Error::Transient(_)) {
                        self.check_topic().await?;
                    }
                    return Err(error);
                }
            }
            self.failing = false;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use dqstream_sdk::{CheckResult, Output};
    use rdkafka::{
        ClientConfig, ClientContext,
        error::KafkaError,
        mocking::MockCluster,
        producer::{DefaultProducerContext, FutureRecord},
        types::{RDKafkaErrorCode as Code, RDKafkaRespErr},
    };

    use super::{
        KafkaOutput, KafkaOutputConfig, Message, REFUSAL_EXPIRES, REFUSED_FOR, Refusals, groups,
        is_refusal,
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

    fn result() -> CheckResult {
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
        let message = [("k".to_string(), b"v".to_vec())];
        output.send(&message).await.expect_err("no such topic");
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

        output.send(&message).await.expect_err("no such topic");

        assert!(output.absence.is_doubted());
    }

    /// Messages with a key of one byte and bodies of these lengths.
    fn messages(bodies: &[usize]) -> Vec<Message> {
        bodies
            .iter()
            .map(|&length| ("k".to_string(), vec![0; length]))
            .collect()
    }

    /// The body lengths of each group.
    fn grouped(bodies: &[usize], limit: usize) -> Vec<Vec<usize>> {
        groups(&messages(bodies), limit)
            .map(|group| group.iter().map(|(_, body)| body.len()).collect())
            .collect()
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
}
