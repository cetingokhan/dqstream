// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Which partitions the consumer group has taken away from a consumer.

use std::{
    collections::BTreeSet,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use rdkafka::{
    ClientContext, TopicPartitionList,
    consumer::{ConsumerContext, Rebalance},
    topic_partition_list::TopicPartitionListElem,
};
use tracing::warn;

/// The context of a consumer: notes what each rebalance takes away, until the source asks.
///
/// `librdkafka` calls it while the consumer is polled, so a partition is noted before anything
/// that is read from it again is received.
#[derive(Debug, Default)]
pub(crate) struct Rebalances {
    /// The topic, if several consumers of this process share it. One without a partition is then
    /// a worker too many, and not an instance that stands by.
    shared: Option<String>,
    /// Whether something lost waits to be taken. It is asked for every message, so that the
    /// lock is taken only after a rebalance.
    lost: AtomicBool,
    /// What the consumer has and what it lost.
    partitions: Mutex<Partitions>,
}

/// Partition numbers of the one topic of the consumer.
#[derive(Debug, Default)]
struct Partitions {
    /// What the consumer has now.
    assigned: BTreeSet<i32>,
    /// What it lost and the source has not taken yet, whether or not it has it again.
    revoked: BTreeSet<i32>,
}

impl Rebalances {
    /// The context of one of several consumers that share a topic in this process.
    ///
    /// # Arguments
    ///
    /// * `topic` - for the log, when there is no partition for this consumer.
    pub(crate) fn sharing(topic: String) -> Self {
        Self {
            shared: Some(topic),
            ..Self::default()
        }
    }

    /// The partitions lost since the last call, in order.
    pub(crate) fn take_revoked(&self) -> Vec<i32> {
        if !self.lost.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut partitions = self.partitions();
        self.lost.store(false, Ordering::Release);
        std::mem::take(&mut partitions.revoked)
            .into_iter()
            .collect()
    }

    /// Whether the partition was lost and [`Rebalances::take_revoked`] has not returned it yet.
    ///
    /// # Arguments
    ///
    /// * `partition` - a partition number of the topic.
    pub(crate) fn is_revoked(&self, partition: i32) -> bool {
        self.partitions().revoked.contains(&partition)
    }

    /// The partitions, also after a panic elsewhere: they are never left half changed.
    fn partitions(&self) -> MutexGuard<'_, Partitions> {
        self.partitions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The partition numbers of a list.
///
/// # Arguments
///
/// * `list` - partitions of the one topic of the consumer.
fn numbers(list: &TopicPartitionList) -> Vec<i32> {
    // `rdkafka` 0.36 reads an empty list through a null pointer, which ends a debug build.
    if list.count() == 0 {
        return Vec::new();
    }
    let elements = list.elements();
    elements
        .iter()
        .map(TopicPartitionListElem::partition)
        .collect()
}

impl ClientContext for Rebalances {}

impl ConsumerContext for Rebalances {
    fn pre_rebalance(&self, rebalance: &Rebalance<'_>) {
        let mut partitions = self.partitions();
        let Partitions { assigned, revoked } = &mut *partitions;
        match rebalance {
            Rebalance::Assign(list) => {
                assigned.extend(numbers(list));
                if let Some(topic) = &self.shared
                    && assigned.is_empty()
                {
                    warn!(
                        topic,
                        "No partition for a worker: its group has more consumers than the topic \
                         has partitions"
                    );
                }
            }
            // All of them with the eager protocol, only those that move with the cooperative one.
            Rebalance::Revoke(list) => {
                for partition in numbers(list) {
                    assigned.remove(&partition);
                    revoked.insert(partition);
                }
            }
            // The default handling then gives up everything.
            Rebalance::Error(_) => revoked.append(assigned),
        }
        // Stored while the lock is held, as taking does.
        self.lost.store(!revoked.is_empty(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use rdkafka::{
        TopicPartitionList,
        consumer::{ConsumerContext, Rebalance},
        error::KafkaError,
        types::RDKafkaErrorCode,
    };

    use super::Rebalances;

    fn list(partitions: &[i32]) -> TopicPartitionList {
        let mut list = TopicPartitionList::new();
        for partition in partitions {
            list.add_partition("t", *partition);
        }
        list
    }

    #[test]
    fn keeps_what_was_lost_until_asked_even_if_it_came_back() {
        let rebalances = Rebalances::default();
        rebalances.pre_rebalance(&Rebalance::Assign(&list(&[0, 1])));
        assert_eq!(rebalances.take_revoked(), [0; 0]);

        rebalances.pre_rebalance(&Rebalance::Revoke(&list(&[0, 1])));
        rebalances.pre_rebalance(&Rebalance::Assign(&list(&[1])));
        assert!(rebalances.is_revoked(1));
        assert_eq!(rebalances.take_revoked(), [0, 1]);
        assert!(!rebalances.is_revoked(1));
        assert_eq!(rebalances.take_revoked(), [0; 0]);
    }

    #[test]
    fn takes_an_assignment_without_a_partition() {
        // As `librdkafka` hands it over: with no room for a partition either.
        let none = TopicPartitionList::with_capacity(0);
        let rebalances = Rebalances::sharing("t".into());
        rebalances.pre_rebalance(&Rebalance::Assign(&none));
        rebalances.pre_rebalance(&Rebalance::Revoke(&none));
        assert_eq!(rebalances.take_revoked(), [0; 0]);
    }

    #[test]
    fn a_failed_rebalance_loses_everything_that_was_assigned() {
        let rebalances = Rebalances::default();
        rebalances.pre_rebalance(&Rebalance::Assign(&list(&[2, 5])));
        rebalances.pre_rebalance(&Rebalance::Error(KafkaError::Rebalance(
            RDKafkaErrorCode::Fail,
        )));
        assert_eq!(rebalances.take_revoked(), [2, 5]);
    }
}
