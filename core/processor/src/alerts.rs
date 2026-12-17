// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Failing windows in a row, for the checks that alert only after several of them.
//!
//! Each such check counts in every lane on its own. A window can be read and closed again, after
//! a restart, a failed commit, a rewind or a rebalance, and must not count twice. So a counter
//! remembers where each counted window ended and what the count was then. A window that closes
//! first drops whatever was counted from its first position on, and counts from what is left.
//! Reading the same records again therefore gives the same numbers, and a lane rewound to before
//! everything that is remembered starts from zero.
//!
//! After a restart, and after a lane was taken away, others may have read on in between. A count
//! is then continued only if reading resumes right behind a counted window, and starts from zero
//! otherwise. Positions that no record has, as transaction markers and compaction leave them,
//! cannot be told apart from records that were missed: better to alert later than without cause.

use std::collections::BTreeMap;

use dqstream_sdk::Status;
use serde::{Deserialize, Serialize};

use crate::TargetSpec;

/// Most windows one counter remembers. More pile up only while positions cannot be committed;
/// the oldest are then forgotten.
const MAX_WINDOWS: usize = 16_384;

/// The count of one check in one lane, in the form in which it is kept across restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertCounter {
    /// The lane that is counted.
    pub lane: u32,
    /// The field of the check.
    pub target: String,
    /// The name of the check.
    pub check: String,
    /// The last position of each remembered window and the failing windows in a row up to it,
    /// oldest first. Never empty.
    pub windows: Vec<(u128, u32)>,
}

/// What is remembered of one check in one lane.
#[derive(Default)]
struct History {
    /// As [`AlertCounter::windows`].
    windows: Vec<(u128, u32)>,
    /// The lane was not read continuously since the last counted window: the process was
    /// restarted, or the lane was taken away.
    interrupted: bool,
}

/// The counters of one pipeline.
#[derive(Default)]
pub(crate) struct Alerts {
    /// By lane and by the index of the check over all fields.
    counters: BTreeMap<(u32, usize), History>,
    /// The position committed last in each lane. Windows up to it are not read again.
    committed: BTreeMap<u32, u128>,
}

impl Alerts {
    /// Counts a window and returns the failing windows in a row, this one included.
    ///
    /// A window that passed ends the row. One that the check could not decide neither ends it
    /// nor makes it longer.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane of the window.
    /// * `check` - index of the check over all fields.
    /// * `first` - first position of the window.
    /// * `last` - last position of the window.
    /// * `status` - what the check decided.
    pub(crate) fn count(
        &mut self,
        lane: u32,
        check: usize,
        first: u128,
        last: u128,
        status: Status,
    ) -> u32 {
        let history = self.counters.entry((lane, check)).or_default();
        let windows = &mut history.windows;
        // Of the committed windows, only the latest says anything about the next one.
        if let Some(&committed) = self.committed.get(&lane) {
            let done = windows.partition_point(|&(end, _)| end <= committed);
            windows.drain(..done.saturating_sub(1));
        }
        // What is read again is counted again.
        windows.truncate(windows.partition_point(|&(end, _)| end < first));
        // Whatever lies between was not counted here, and may have been anything.
        if std::mem::take(&mut history.interrupted)
            && windows
                .last()
                .is_some_and(|&(end, _)| end.checked_add(1) != Some(first))
        {
            windows.clear();
        }
        let before = windows.last().map_or(0, |&(_, failures)| failures);
        let failures = match status {
            Status::Failed => before.saturating_add(1),
            Status::Passed => 0,
            Status::Error => before,
        };
        if windows.len() >= MAX_WINDOWS {
            windows.remove(0);
        }
        windows.push((last, failures));
        failures
    }

    /// Notes that everything up to a position was committed.
    ///
    /// Nothing is forgotten before the lane's next window is counted: a source that lost the
    /// lane reports that first, although its commit seemed to succeed.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    /// * `position` - the last committed record, inclusive.
    pub(crate) fn committed(&mut self, lane: u32, position: u128) {
        self.committed.insert(lane, position);
    }

    /// Forgets what was committed in lanes that were taken away. The counts stay, for when the
    /// lanes come back, to be continued if nothing was read in between.
    ///
    /// # Arguments
    ///
    /// * `lanes` - the lanes that were taken away.
    pub(crate) fn revoked(&mut self, lanes: &[u32]) {
        for &lane in lanes {
            self.committed.remove(&lane);
            for (_, history) in self.counters.range_mut((lane, 0)..=(lane, usize::MAX)) {
                history.interrupted = true;
            }
        }
    }

    /// Every counter, with the names of its check.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    pub(crate) fn save(&self, targets: &[TargetSpec]) -> Vec<AlertCounter> {
        let names: Vec<_> = names(targets).collect();
        self.counters
            .iter()
            .filter_map(|(&(lane, check), history)| {
                let &(target, check, _) = names.get(check)?;
                Some(AlertCounter {
                    lane,
                    target: target.to_string(),
                    check: check.to_string(),
                    windows: history.windows.clone(),
                })
            })
            .collect()
    }

    /// Takes over counters that were saved earlier, to be continued where reading resumes. Those
    /// of checks that are not configured, or
    /// no longer alert after several windows, are dropped.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    /// * `saved` - what [`Alerts::save`] returned.
    pub(crate) fn restore(&mut self, targets: &[TargetSpec], saved: Vec<AlertCounter>) {
        for counter in saved {
            let index = names(targets).position(|(target, check, counted)| {
                counted && target == counter.target && check == counter.check
            });
            if let Some(index) = index {
                let history = History {
                    windows: counter.windows,
                    interrupted: true,
                };
                self.counters.insert((counter.lane, index), history);
            }
        }
    }
}

/// The field and name of every check, in the order of the fields, and whether it is counted.
///
/// # Arguments
///
/// * `targets` - the fields.
fn names(targets: &[TargetSpec]) -> impl Iterator<Item = (&str, &str, bool)> {
    targets.iter().flat_map(|target| {
        target.checks.iter().map(|check| {
            (
                target.field.as_str(),
                check.name.as_str(),
                check.alert_after.is_some(),
            )
        })
    })
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::Status::{Error, Failed, Passed};

    use super::{Alerts, MAX_WINDOWS};

    #[test]
    fn remembers_little_while_commits_work_and_no_more_than_a_limit_without_them() {
        let mut alerts = Alerts::default();
        for position in 0..100 {
            assert_eq!(
                alerts.count(0, 0, position, position, Failed),
                u32::try_from(position).expect("small") + 1
            );
            alerts.committed(0, position);
        }
        // The last committed window and the one after it.
        assert_eq!(alerts.counters[&(0, 0)].windows.len(), 2);

        for position in 0..2 * MAX_WINDOWS as u128 {
            alerts.count(1, 0, position, position, Failed);
        }
        assert_eq!(alerts.counters[&(1, 0)].windows.len(), MAX_WINDOWS);
    }

    #[test]
    fn a_commit_counts_only_until_the_lane_is_taken_away() {
        let mut alerts = Alerts::default();
        alerts.count(0, 0, 0, 9, Failed);
        alerts.count(0, 0, 10, 19, Failed);
        // A commit that did nothing, because the lane was gone already.
        alerts.committed(0, 19);
        alerts.revoked(&[0]);

        // The records are read again from the position that really was committed.
        assert_eq!(alerts.count(0, 0, 10, 19, Failed), 2);
    }

    #[test]
    fn a_passed_window_ends_the_row_and_an_undecided_one_does_not() {
        let mut alerts = Alerts::default();
        let counted: Vec<u32> = (0..)
            .zip([Failed, Error, Failed, Passed, Error, Failed])
            .map(|(position, status)| alerts.count(0, 0, position, position, status))
            .collect();
        assert_eq!(counted, [1, 1, 2, 0, 0, 1]);
    }
}
