// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Whether a topic is gone, or only unknown for a moment.
//!
//! Brokers can say that they do not know a topic although it is there: it was just created, or
//! its metadata has not reached every broker yet. One such report is only noted. The brokers are
//! asked [`ASK_AGAIN_AFTER`] later, and the topic is gone if they do not know it then and still
//! do not [`CONFIRM_AFTER`] after that. Answers that are further apart than [`STALE_AFTER`] do
//! not confirm each other: nothing is known about what the brokers said meanwhile.

use std::{
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use dqstream_sdk::Error;
use rdkafka::{
    client::{Client, ClientContext},
    error::{KafkaError, KafkaResult},
    types::RDKafkaErrorCode as Code,
};

use crate::errors::classify;

/// How long after the brokers first say that they do not know a topic they are asked again.
const ASK_AGAIN_AFTER: Duration = Duration::from_secs(30);

/// How long after they answer that they do not know it they have to say so once more.
const CONFIRM_AFTER: Duration = Duration::from_secs(10);

/// How far apart two answers may be and still confirm each other. A sink asks only after a
/// failed send, so its answers can be a minute apart (the longest wait between retries plus the
/// time a send takes to fail); this leaves room for that, and still keeps an answer from long ago
/// from confirming one that comes after a long stretch of failures.
const STALE_AFTER: Duration = Duration::from_mins(5);

/// How long the brokers may take to answer that question.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether the code says that a topic, or a partition of it, is not known.
///
/// # Arguments
///
/// * `code` - of an error of the client or of an answer of the brokers.
fn is_unknown(code: Code) -> bool {
    matches!(
        code,
        Code::UnknownTopicOrPartition
            | Code::UnknownTopic
            | Code::UnknownPartition
            | Code::UnknownTopicId
    )
}

/// Asks the brokers about one topic and returns the error they report for it, if any. Blocks
/// for at most [`ANSWER_TIMEOUT`]. A consumer does not create the topic by asking.
///
/// # Arguments
///
/// * `client` - the client of a consumer or producer.
/// * `topic` - the topic asked about.
///
/// # Errors
///
/// Returns the error of the client if no answer arrives.
pub(crate) fn ask<C: ClientContext>(client: &Client<C>, topic: &str) -> KafkaResult<Option<Code>> {
    let metadata = client.fetch_metadata(Some(topic), ANSWER_TIMEOUT)?;
    Ok(metadata
        .topics()
        .iter()
        .find(|answer| answer.name() == topic)
        .and_then(rdkafka::metadata::MetadataTopic::error)
        .map(Code::from))
}

/// Why the brokers are to be asked about a topic.
#[derive(Debug, Clone, Copy)]
struct Doubt {
    /// When to ask them next.
    ask_at: Instant,
    /// When they first answered that they do not know it, in the run of answers that confirm each
    /// other.
    unknown_since: Option<Instant>,
    /// When they last answered that they do not know it.
    unknown_last: Option<Instant>,
}

impl Doubt {
    /// A doubt that nobody has been asked about.
    ///
    /// # Arguments
    ///
    /// * `ask_at` - when to ask.
    fn new(ask_at: Instant) -> Self {
        Self {
            ask_at,
            unknown_since: None,
            unknown_last: None,
        }
    }
}

/// The doubt whether the topic of one client is still there.
#[derive(Debug, Default)]
pub(crate) struct Absence {
    /// Whether there is a doubt. A source clears it for every record, so that the lock is taken
    /// only if there is one.
    doubted: AtomicBool,
    /// The doubt, if there is one.
    doubt: Mutex<Option<Doubt>>,
}

impl Absence {
    /// Takes note of an error. If it says that the topic is not known, and nothing said so
    /// before, the brokers are asked about it [`ASK_AGAIN_AFTER`] from now.
    ///
    /// # Arguments
    ///
    /// * `error` - what the Kafka client reported.
    pub(crate) fn note(&self, error: &KafkaError) {
        if error.rdkafka_error_code().is_some_and(is_unknown) {
            let mut doubt = self.doubt();
            doubt.get_or_insert_with(|| Doubt::new(Instant::now() + ASK_AGAIN_AFTER));
            // Stored while the lock is held, so that the flag and the doubt cannot disagree.
            self.doubted.store(true, Ordering::Release);
            drop(doubt);
        }
    }

    /// Forgets the doubt, because the topic was seen to be there.
    pub(crate) fn clear(&self) {
        if self.doubted.load(Ordering::Acquire) {
            let mut doubt = self.doubt();
            *doubt = None;
            // Stored while the lock is held, so that the flag and the doubt cannot disagree.
            self.doubted.store(false, Ordering::Release);
            drop(doubt);
        }
    }

    /// Whether there is a doubt.
    #[cfg(test)]
    pub(crate) fn is_doubted(&self) -> bool {
        self.doubt().is_some()
    }

    /// Asks the brokers, if it is time to, and decides.
    ///
    /// # Arguments
    ///
    /// * `topic` - the topic of the client, for the message.
    /// * `ask` - returns what the brokers report for it; runs on a thread that may block.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the topic is gone, or may not be looked at.
    pub(crate) async fn settle(
        &self,
        topic: &str,
        ask: impl FnOnce() -> KafkaResult<Option<Code>> + Send + 'static,
    ) -> Result<(), Error> {
        if !self.is_due(Instant::now()) {
            return Ok(());
        }
        let answer = tokio::task::spawn_blocking(ask)
            .await
            .map_err(|e| Error::Permanent(format!("the task asking for a topic failed: {e}")))?;
        self.weigh(topic, &answer, Instant::now())
    }

    /// Whether the brokers are to be asked.
    ///
    /// # Arguments
    ///
    /// * `now` - the time to compare with.
    fn is_due(&self, now: Instant) -> bool {
        self.doubt().is_some_and(|doubt| now >= doubt.ask_at)
    }

    /// Decides what an answer of the brokers means.
    ///
    /// # Arguments
    ///
    /// * `topic` - the topic asked about.
    /// * `answer` - what was reported for it, or why there is no answer.
    /// * `now` - when the answer arrived.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the topic is gone, or may not be looked at.
    fn weigh(
        &self,
        topic: &str,
        answer: &KafkaResult<Option<Code>>,
        now: Instant,
    ) -> Result<(), Error> {
        let error = match answer {
            Ok(Some(code)) if is_unknown(*code) => return self.unknown(topic, now),
            Ok(code) => code.map(KafkaError::MetadataFetch),
            Err(error) => Some(error.clone()),
        };
        if let Some(error) = error
            && let refused @ Error::Permanent(_) =
                classify(&format!("cannot look up topic '{topic}'"), &error)
        {
            return Err(refused);
        }
        if answer.is_ok() {
            self.clear();
        } else if let Some(doubt) = self.doubt().as_mut() {
            // Without an answer the doubt stays, and they are asked again later.
            doubt.ask_at = now + ASK_AGAIN_AFTER;
        }
        Ok(())
    }

    /// Takes an answer that the topic is not known.
    ///
    /// Two answers confirm each other only if they are at most [`STALE_AFTER`] apart. If the last
    /// answer is older, the run starts again with this one.
    ///
    /// # Arguments
    ///
    /// * `topic` - the topic asked about.
    /// * `now` - when the answer arrived.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if they said the same [`CONFIRM_AFTER`] ago or longer.
    fn unknown(&self, topic: &str, now: Instant) -> Result<(), Error> {
        let mut guard = self.doubt();
        let doubt = guard.get_or_insert_with(|| Doubt::new(now));
        // Stored while the lock is held, so that the flag and the doubt cannot disagree.
        self.doubted.store(true, Ordering::Release);
        if doubt
            .unknown_last
            .is_some_and(|last| now.duration_since(last) > STALE_AFTER)
        {
            doubt.unknown_since = None;
        }
        doubt.unknown_last = Some(now);
        let since = *doubt.unknown_since.get_or_insert(now);
        if now.duration_since(since) >= CONFIRM_AFTER {
            return Err(Error::Permanent(format!(
                "topic '{topic}' is gone: the brokers do not know it"
            )));
        }
        doubt.ask_at = since + CONFIRM_AFTER;
        Ok(())
    }

    /// The doubt, also after a panic elsewhere: it is never left half changed.
    fn doubt(&self) -> MutexGuard<'_, Option<Doubt>> {
        self.doubt.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use dqstream_sdk::Error;
    use rdkafka::{error::KafkaError, types::RDKafkaErrorCode as Code};

    use super::{ASK_AGAIN_AFTER, Absence, CONFIRM_AFTER, STALE_AFTER};

    fn report(code: Code) -> KafkaError {
        KafkaError::MessageConsumption(code)
    }

    /// Long enough after now for a doubt raised now to be settled.
    fn later() -> Instant {
        Instant::now() + ASK_AGAIN_AFTER + Duration::from_secs(1)
    }

    #[test]
    fn asks_only_some_time_after_the_topic_was_first_unknown() {
        let absence = Absence::default();
        absence.note(&report(Code::BrokerTransportFailure));
        assert!(!absence.is_due(later()), "nothing about the topic");

        absence.note(&report(Code::UnknownTopicOrPartition));
        assert!(!absence.is_due(Instant::now()));
        assert!(absence.is_due(later()));

        absence.clear();
        assert!(!absence.is_due(later()));
    }

    #[test]
    fn a_topic_is_gone_when_asked_twice_and_unknown_both_times() {
        for code in [Code::UnknownTopicOrPartition, Code::UnknownTopic] {
            let absence = Absence::default();
            let first = Instant::now();
            let weigh = |at| absence.weigh("orders", &Ok(Some(code)), at);

            weigh(first).expect("one answer is not enough");
            assert!(!absence.is_due(first), "not asked again at once");
            assert!(absence.is_due(first + CONFIRM_AFTER));
            weigh(first + CONFIRM_AFTER / 2).expect("too soon to count");

            let outcome = weigh(first + CONFIRM_AFTER);
            let Err(Error::Permanent(message)) = outcome else {
                panic!("{code:?}: {outcome:?}");
            };
            assert!(message.contains("topic 'orders' is gone"), "{message}");
        }
    }

    #[test]
    fn an_answer_after_a_failed_asking_does_not_confirm_the_one_before() {
        let absence = Absence::default();
        let first = Instant::now();
        let weigh = |answer: &_, at| absence.weigh("orders", answer, at);
        let unknown = Ok(Some(Code::UnknownTopic));
        let silence = Err(KafkaError::MetadataFetch(Code::BrokerTransportFailure));

        weigh(&unknown, first).expect("one answer");
        // The asking after it fails, and the next answer comes much later.
        weigh(&silence, first + CONFIRM_AFTER).expect("no verdict");
        let again = first + STALE_AFTER + Duration::from_secs(1);
        weigh(&unknown, again).expect("the first answer is too old to count");

        let outcome = weigh(&unknown, again + CONFIRM_AFTER);
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
    }

    #[test]
    fn answers_a_few_minutes_apart_still_confirm_each_other() {
        let absence = Absence::default();
        let first = Instant::now();
        let unknown = Ok(Some(Code::UnknownTopic));
        absence
            .weigh("orders", &unknown, first)
            .expect("one answer");
        // The longest gap that still counts.
        let outcome = absence.weigh("orders", &unknown, first + STALE_AFTER);
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
    }

    #[test]
    fn a_topic_that_is_there_when_asked_is_not_doubted_any_more() {
        for answer in [None, Some(Code::LeaderNotAvailable)] {
            let absence = Absence::default();
            let first = Instant::now();
            absence.note(&report(Code::UnknownTopic));
            absence
                .weigh("orders", &Ok(Some(Code::UnknownTopic)), first)
                .expect("one answer");
            absence
                .weigh("orders", &Ok(answer), first + CONFIRM_AFTER)
                .expect("it is there");
            assert!(!absence.is_doubted(), "{answer:?}");

            // What was answered before it was seen does not count any more.
            absence
                .weigh(
                    "orders",
                    &Ok(Some(Code::UnknownTopic)),
                    first + CONFIRM_AFTER * 2,
                )
                .expect("one answer again");
        }
    }

    #[test]
    fn without_an_answer_the_brokers_are_asked_again() {
        let absence = Absence::default();
        absence.note(&report(Code::UnknownTopic));
        let silence = KafkaError::MetadataFetch(Code::BrokerTransportFailure);
        absence
            .weigh("orders", &Err(silence), Instant::now())
            .expect("no verdict");
        assert!(!absence.is_due(Instant::now()));
        assert!(absence.is_due(later()));
    }

    #[test]
    fn a_topic_that_may_not_be_looked_at_stops_too() {
        let answer = Ok(Some(Code::TopicAuthorizationFailed));
        let outcome = Absence::default().weigh("orders", &answer, Instant::now());
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
    }
}
