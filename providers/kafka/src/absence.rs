// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Whether a topic is gone, or only unknown for a moment.
//!
//! Brokers can say that they do not know a topic although it is there: it was just created, or
//! its metadata has not reached every broker yet. One such answer is only noted. The topic is
//! gone if the brokers, asked again [`ASK_AGAIN_AFTER`] later, still do not know it.

use std::{
    sync::{Mutex, MutexGuard, PoisonError},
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

/// The doubt whether the topic of one client is still there.
#[derive(Debug, Default)]
pub(crate) struct Absence {
    /// When the brokers are to be asked; `None` while there is no doubt.
    ask_at: Mutex<Option<Instant>>,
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
            self.ask_at()
                .get_or_insert_with(|| Instant::now() + ASK_AGAIN_AFTER);
        }
    }

    /// Forgets the doubt, because the topic was seen to be there.
    pub(crate) fn clear(&self) {
        *self.ask_at() = None;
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
        self.weigh(topic, answer)
    }

    /// Whether the brokers are to be asked.
    ///
    /// # Arguments
    ///
    /// * `now` - the time to compare with.
    fn is_due(&self, now: Instant) -> bool {
        self.ask_at().is_some_and(|at| now >= at)
    }

    /// Decides what an answer of the brokers means.
    ///
    /// # Arguments
    ///
    /// * `topic` - the topic asked about.
    /// * `answer` - what was reported for it, or why there is no answer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Permanent`] if the topic is gone, or may not be looked at.
    fn weigh(&self, topic: &str, answer: KafkaResult<Option<Code>>) -> Result<(), Error> {
        let answered = answer.is_ok();
        let error = match answer {
            Ok(Some(code)) if is_unknown(code) => {
                return Err(Error::Permanent(format!(
                    "topic '{topic}' is gone: the brokers do not know it"
                )));
            }
            Ok(code) => code.map(KafkaError::MetadataFetch),
            Err(error) => Some(error),
        };
        if let Some(error) = error
            && let refused @ Error::Permanent(_) =
                classify(&format!("cannot look up topic '{topic}'"), &error)
        {
            return Err(refused);
        }
        // Without an answer the doubt stays, and they are asked again later.
        *self.ask_at() = (!answered).then(|| Instant::now() + ASK_AGAIN_AFTER);
        Ok(())
    }

    /// The time to ask, also after a panic elsewhere: it is never left half changed.
    fn ask_at(&self) -> MutexGuard<'_, Option<Instant>> {
        self.ask_at.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use dqstream_sdk::Error;
    use rdkafka::{error::KafkaError, types::RDKafkaErrorCode as Code};

    use super::{ASK_AGAIN_AFTER, Absence};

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
    fn a_topic_still_unknown_when_asked_is_gone() {
        for code in [Code::UnknownTopicOrPartition, Code::UnknownTopic] {
            let outcome = Absence::default().weigh("orders", Ok(Some(code)));
            let Err(Error::Permanent(message)) = outcome else {
                panic!("{code:?}: {outcome:?}");
            };
            assert!(message.contains("topic 'orders' is gone"), "{message}");
        }
    }

    #[test]
    fn a_topic_that_is_there_when_asked_is_not_doubted_any_more() {
        for answer in [None, Some(Code::LeaderNotAvailable)] {
            let absence = Absence::default();
            absence.note(&report(Code::UnknownTopic));
            absence.weigh("orders", Ok(answer)).expect("it is there");
            assert!(!absence.is_due(later()), "{answer:?}");
        }
    }

    #[test]
    fn without_an_answer_the_brokers_are_asked_again() {
        let absence = Absence::default();
        absence.note(&report(Code::UnknownTopic));
        let silence = KafkaError::MetadataFetch(Code::BrokerTransportFailure);
        absence.weigh("orders", Err(silence)).expect("no verdict");
        assert!(!absence.is_due(Instant::now()));
        assert!(absence.is_due(later()));
    }

    #[test]
    fn a_topic_that_may_not_be_looked_at_stops_too() {
        let outcome = Absence::default().weigh("orders", Ok(Some(Code::TopicAuthorizationFailed)));
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
    }
}
