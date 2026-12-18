// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Which Kafka errors are worth trying again.

use dqstream_sdk::Error;
use rdkafka::{error::KafkaError, types::RDKafkaErrorCode as Code};

/// Sorts a Kafka error. Anything not known to be hopeless is tried again, because brokers come
/// back and topics get created. A single report of an unknown topic is one of those; whether the
/// topic is gone is decided by [`crate::absence`].
///
/// # Arguments
///
/// * `what` - what was being done, the start of the message.
/// * `error` - what the Kafka client reported.
pub(crate) fn classify(what: &str, error: &KafkaError) -> Error {
    let message = format!("{what}: {error}");
    match error.rdkafka_error_code() {
        Some(
            Code::TopicAuthorizationFailed
            | Code::GroupAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::Authentication
            | Code::SaslAuthenticationFailed
            | Code::UnsupportedSASLMechanism
            | Code::IllegalSASLState
            | Code::MessageSizeTooLarge
            | Code::Fatal,
        ) => Error::Permanent(message),
        _ => Error::Transient(message),
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::Error;
    use rdkafka::{error::KafkaError, types::RDKafkaErrorCode as Code};

    use super::classify;

    #[test]
    fn gives_up_only_on_what_cannot_get_better() {
        let kind = |code| classify("reading", &KafkaError::MessageConsumption(code));
        for code in [Code::TopicAuthorizationFailed, Code::Authentication] {
            assert!(matches!(kind(code), Error::Permanent(_)), "{code:?}");
        }
        for code in [Code::BrokerTransportFailure, Code::UnknownTopicOrPartition] {
            assert!(matches!(kind(code), Error::Transient(_)), "{code:?}");
        }
    }
}
