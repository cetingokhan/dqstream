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
//!
//! Windows pile up only while positions cannot be committed. What is remembered is bounded: a
//! counter holds at most [`MAX_WINDOWS`], and all counters of a pipeline together at most
//! [`MAX_TOTAL_WINDOWS`], which they share equally. The oldest are forgotten first, and a count
//! that would have continued from one of them starts from zero.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use dqstream_sdk::Status;
use serde::{Deserialize, Serialize};

use crate::{RecordSpec, TargetSpec};

/// Most windows one counter remembers. More pile up only while positions cannot be committed;
/// the oldest are then forgotten.
const MAX_WINDOWS: usize = 16_384;

/// Most windows all counters of a pipeline remember together: enough for 128 of them to remember
/// [`MAX_WINDOWS`] each, and more share it equally. A counter is a lane and a check that alerts
/// after several windows. At 32 bytes a window this is 64 MiB, and at worst as much again for
/// the room the buffers keep to grow.
const MAX_TOTAL_WINDOWS: usize = 128 * MAX_WINDOWS;

/// The most bytes `counters` counters take: the windows they remember with room to grow, and,
/// while the state is saved, a copy of them and their text.
///
/// # Arguments
///
/// * `counters` - lanes times checks that alert after several windows.
pub(crate) fn memory_bound(counters: usize) -> usize {
    /// A remembered window: 32 bytes in the counter and as much room to grow, 32 in the copy
    /// that is saved and at most about 48 in the file's text.
    const WINDOW: usize = 64 + 32 + 48;
    /// The rest of a counter, its names in the copy included.
    const COUNTER: usize = 256;
    counters.saturating_mul(share(counters).saturating_mul(WINDOW) + COUNTER)
}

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
    /// As [`AlertCounter::windows`]; the oldest is forgotten from the front.
    windows: VecDeque<(u128, u32)>,
    /// The lane was not read continuously since the last counted window: the process was
    /// restarted, or the lane was taken away.
    interrupted: bool,
}

/// One of the processors of a pipeline, and its way to the counters they share.
///
/// The counters stay where they are when a lane goes from one processor to another, so nothing has
/// to be handed over. What the new one reads again was counted already, and is counted again like
/// after any rebalance. The former one may not know yet that it lost the lane, and then must not
/// disturb the count: a lane belongs to the processor that began to read it last.
#[derive(Default)]
pub(crate) struct Counting {
    /// Shared by all processors of the pipeline.
    alerts: Arc<Mutex<Alerts>>,
    /// Which of them this one is.
    reader: usize,
}

impl Counting {
    /// For one more processor that counts together with this one.
    pub(crate) fn join(&self) -> Self {
        let mut alerts = self.lock();
        alerts.joined += 1;
        Self {
            alerts: Arc::clone(&self.alerts),
            reader: alerts.joined,
        }
    }

    /// The counters. A panic while they were locked leaves nothing half done that matters: the
    /// pipeline stops, and what was saved last counts.
    fn lock(&self) -> MutexGuard<'_, Alerts> {
        self.alerts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes that this processor begins to read a lane, which takes it from any other.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    pub(crate) fn begin(&self, lane: u32) {
        self.lock().begin(self.reader, lane);
    }

    /// See [`Alerts::count`]. A lane that another processor reads now is not changed: a window
    /// that is still completed here only learns what it would count as.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane of the window.
    /// * `check` - index of the check over all fields.
    /// * `first` - first position of the window.
    /// * `last` - last position of the window.
    /// * `status` - what the check decided.
    pub(crate) fn count(
        &self,
        lane: u32,
        check: usize,
        first: u128,
        last: u128,
        status: Status,
    ) -> u32 {
        let mut alerts = self.lock();
        if alerts.reads(self.reader, lane) {
            alerts.count(lane, check, first, last, status)
        } else {
            alerts.would_count(lane, check, first, status)
        }
    }

    /// See [`Alerts::committed`].
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    /// * `position` - the last committed record, inclusive.
    pub(crate) fn committed(&self, lane: u32, position: u128) {
        let mut alerts = self.lock();
        if alerts.reads(self.reader, lane) {
            alerts.committed(lane, position);
        }
    }

    /// See [`Alerts::revoked`]. Lanes that another processor reads by now are left alone.
    ///
    /// # Arguments
    ///
    /// * `lanes` - the lanes that were taken away from this processor.
    pub(crate) fn revoked(&self, lanes: &[u32]) {
        let mut alerts = self.lock();
        for &lane in lanes {
            if alerts.reads(self.reader, lane) {
                alerts.readers.remove(&lane);
                alerts.revoked(lane);
            }
        }
    }

    /// See [`Alerts::save`]. It has the counts of all processors.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    /// * `records` - the records, whose checks are indexed after those of the fields.
    pub(crate) fn save(&self, targets: &[TargetSpec], records: &[RecordSpec]) -> Vec<AlertCounter> {
        self.lock().save(targets, records)
    }

    /// See [`Alerts::restore`].
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    /// * `records` - the records, whose checks are indexed after those of the fields.
    /// * `saved` - what [`Counting::save`] returned.
    pub(crate) fn restore(
        &self,
        targets: &[TargetSpec],
        records: &[RecordSpec],
        saved: Vec<AlertCounter>,
    ) {
        self.lock().restore(targets, records, saved);
    }
}

/// The counters of one pipeline.
#[derive(Default)]
struct Alerts {
    /// By lane and by the index of the check over all fields.
    counters: BTreeMap<(u32, usize), History>,
    /// The position committed last in each lane. Windows up to it are not read again.
    committed: BTreeMap<u32, u128>,
    /// Which processor reads each lane.
    readers: BTreeMap<u32, usize>,
    /// How many processors joined the first one.
    joined: usize,
}

impl Alerts {
    /// Whether a lane belongs to a processor.
    ///
    /// # Arguments
    ///
    /// * `reader` - the processor.
    /// * `lane` - the lane.
    fn reads(&self, reader: usize, lane: u32) -> bool {
        self.readers.get(&lane) == Some(&reader)
    }

    /// Gives a lane to the processor that begins to read it. If another one had it, reading may
    /// resume anywhere, as after [`Alerts::revoked`].
    ///
    /// # Arguments
    ///
    /// * `reader` - the processor.
    /// * `lane` - the lane.
    fn begin(&mut self, reader: usize, lane: u32) {
        if self.readers.insert(lane, reader).is_some() {
            self.revoked(lane);
        }
    }

    /// What [`Alerts::count`] would return for a window of a lane that is read elsewhere, without
    /// counting it. Only a window right behind a counted one continues its row.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane of the window.
    /// * `check` - index of the check over all fields.
    /// * `first` - first position of the window.
    /// * `status` - what the check decided.
    fn would_count(&self, lane: u32, check: usize, first: u128, status: Status) -> u32 {
        let before = self.counters.get(&(lane, check)).and_then(|history| {
            let behind = history.windows.partition_point(|&(end, _)| end < first);
            let &(end, failures) = history.windows.get(behind.checked_sub(1)?)?;
            (end.checked_add(1) == Some(first)).then_some(failures)
        });
        row(before.unwrap_or(0), status)
    }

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
    fn count(&mut self, lane: u32, check: usize, first: u128, last: u128, status: Status) -> u32 {
        let known = self.counters.len();
        let limit = share(known);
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
                .back()
                .is_some_and(|&(end, _)| end.checked_add(1) != Some(first))
        {
            windows.clear();
        }
        let before = windows.back().map_or(0, |&(_, failures)| failures);
        let failures = row(before, status);
        while windows.len() >= limit {
            windows.pop_front();
        }
        windows.push_back((last, failures));
        // A counter that is new takes its share from the others.
        if self.counters.len() > known && share(self.counters.len()) < limit {
            self.share_out();
        }
        failures
    }

    /// Cuts every counter down to its share of the total, which shrinks when a counter is added.
    fn share_out(&mut self) {
        let limit = share(self.counters.len());
        for history in self.counters.values_mut() {
            let excess = history.windows.len().saturating_sub(limit);
            if excess > 0 {
                history.windows.drain(..excess);
                // Not after every small cut, as that would move the windows each time.
                if history.windows.capacity() > 2 * history.windows.len() {
                    history.windows.shrink_to_fit();
                }
            }
        }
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
    fn committed(&mut self, lane: u32, position: u128) {
        self.committed.insert(lane, position);
    }

    /// Forgets what was committed in a lane that was taken away. The counts stay, for when the
    /// lane comes back, to be continued if nothing was read in between.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane that was taken away.
    fn revoked(&mut self, lane: u32) {
        self.committed.remove(&lane);
        for (_, history) in self.counters.range_mut((lane, 0)..=(lane, usize::MAX)) {
            history.interrupted = true;
        }
    }

    /// Every counter, with the names of its check.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    /// * `records` - the records, whose checks are indexed after those of the fields.
    fn save(&self, targets: &[TargetSpec], records: &[RecordSpec]) -> Vec<AlertCounter> {
        let names: Vec<_> = names(targets, records).collect();
        self.counters
            .iter()
            .filter_map(|(&(lane, check), history)| {
                let &(target, check, _) = names.get(check)?;
                Some(AlertCounter {
                    lane,
                    target: target.to_string(),
                    check: check.to_string(),
                    windows: history.windows.iter().copied().collect(),
                })
            })
            .collect()
    }

    /// Takes over counters that were saved earlier, to be continued where reading resumes. Those
    /// of checks that are not configured, or no longer alert after several windows, are dropped,
    /// and each remembers no more than its share.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields, in the order the checks are indexed in.
    /// * `records` - the records, whose checks are indexed after those of the fields.
    /// * `saved` - what [`Alerts::save`] returned.
    fn restore(
        &mut self,
        targets: &[TargetSpec],
        records: &[RecordSpec],
        saved: Vec<AlertCounter>,
    ) {
        for counter in saved {
            let index = names(targets, records).position(|(target, check, counted)| {
                counted && target == counter.target && check == counter.check
            });
            if let Some(index) = index {
                let history = History {
                    windows: counter.windows.into(),
                    interrupted: true,
                };
                self.counters.insert((counter.lane, index), history);
            }
        }
        self.share_out();
    }
}

/// Failing windows in a row after one more.
///
/// # Arguments
///
/// * `before` - those before it.
/// * `status` - what the check decided about it.
fn row(before: u32, status: Status) -> u32 {
    match status {
        Status::Failed => before.saturating_add(1),
        Status::Passed => 0,
        Status::Error => before,
    }
}

/// Most windows each of `counters` counters remembers, and at least the latest one.
///
/// # Arguments
///
/// * `counters` - how many counters share [`MAX_TOTAL_WINDOWS`].
fn share(counters: usize) -> usize {
    (MAX_TOTAL_WINDOWS / counters.max(1)).clamp(1, MAX_WINDOWS)
}

/// The target and name of every check, those of the fields first, and whether it is counted.
///
/// # Arguments
///
/// * `targets` - the fields.
/// * `records` - the records.
fn names<'a>(
    targets: &'a [TargetSpec],
    records: &'a [RecordSpec],
) -> impl Iterator<Item = (&'a str, &'a str, bool)> {
    let fields = targets.iter().flat_map(|target| {
        let of = target.field.as_str();
        target.checks.iter().map(move |check| (of, check.id()))
    });
    let records = records.iter().flat_map(|record| {
        let of = record.name.as_str();
        record.checks.iter().map(move |check| (of, check.id()))
    });
    fields
        .chain(records)
        .map(|(target, (check, counted))| (target, check, counted))
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Instant};

    use dqstream_sdk::Status::{Error, Failed, Passed};

    use super::{AlertCounter, Alerts, MAX_TOTAL_WINDOWS, MAX_WINDOWS, share};
    use crate::{CheckSpec, TargetSpec, ViolationSettings};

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
        let windows = &alerts.counters[&(1, 0)].windows;
        assert_eq!(windows.len(), MAX_WINDOWS);
        // The oldest were forgotten, and the count went on without them.
        let failures = u32::try_from(MAX_WINDOWS).expect("small");
        assert_eq!(windows.front(), Some(&(MAX_WINDOWS as u128, failures + 1)));
        assert_eq!(
            windows.back(),
            Some(&(2 * MAX_WINDOWS as u128 - 1, 2 * failures))
        );
    }

    #[test]
    fn a_window_read_again_after_the_oldest_were_forgotten_is_counted_from_what_is_left() {
        let mut alerts = Alerts::default();
        let limit = MAX_WINDOWS as u128;
        // More than the limit, so that the oldest windows are gone.
        for position in 0..limit + limit / 2 {
            alerts.count(0, 0, position, position, Failed);
        }
        let at = limit + 10;
        assert_eq!(
            alerts.count(0, 0, at, at, Failed),
            u32::try_from(at + 1).expect("small")
        );
        assert_eq!(
            alerts.counters[&(0, 0)].windows.back().map(|&(end, _)| end),
            Some(at)
        );

        // One that was forgotten has nothing to continue from.
        assert_eq!(alerts.count(0, 0, 5, 5, Failed), 1);
    }

    #[test]
    fn a_commit_counts_only_until_the_lane_is_taken_away() {
        let mut alerts = Alerts::default();
        alerts.count(0, 0, 0, 9, Failed);
        alerts.count(0, 0, 10, 19, Failed);
        // A commit that did nothing, because the lane was gone already.
        alerts.committed(0, 19);
        alerts.revoked(0);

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

    #[test]
    fn counters_remember_all_they_may_until_there_are_more_than_the_total_allows() {
        let most = MAX_TOTAL_WINDOWS / MAX_WINDOWS;
        assert_eq!(share(1), MAX_WINDOWS);
        assert_eq!(share(most), MAX_WINDOWS);
        assert!(share(most + 1) < MAX_WINDOWS);
        // Together, never more than the total.
        for counters in 1..=10_000 {
            assert!(
                counters * share(counters) <= MAX_TOTAL_WINDOWS,
                "{counters}"
            );
        }
        // The size that the documentation gives.
        assert_eq!(
            MAX_TOTAL_WINDOWS * std::mem::size_of::<(u128, u32)>(),
            64 << 20
        );
    }

    #[test]
    fn a_counter_that_is_added_takes_its_share_from_the_others() {
        let mut alerts = Alerts::default();
        for position in 0..MAX_WINDOWS as u128 {
            alerts.count(0, 0, position, position, Failed);
        }
        let failures = u32::try_from(MAX_WINDOWS).expect("small");

        for lane in 1..1_000 {
            alerts.count(lane, 0, 0, 0, Failed);
        }
        let each = MAX_TOTAL_WINDOWS / 1_000;
        let windows = &alerts.counters[&(0, 0)].windows;
        // The oldest windows went, and the room with them.
        assert_eq!(windows.len(), each);
        assert_eq!(windows.back(), Some(&(MAX_WINDOWS as u128 - 1, failures)));
        assert!(windows.capacity() <= 2 * each);

        // It counts on from what is left, within its share.
        let position = MAX_WINDOWS as u128;
        assert_eq!(alerts.count(0, 0, position, position, Failed), failures + 1);
        assert_eq!(alerts.counters[&(0, 0)].windows.len(), each);
        let together: usize = alerts.counters.values().map(|h| h.windows.len()).sum();
        assert!(together <= MAX_TOTAL_WINDOWS);
    }

    #[test]
    fn counters_that_are_taken_over_are_cut_to_their_share() {
        let targets = [TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![CheckSpec {
                name: "x".into(),
                kind: "strict".into(),
                violations: ViolationSettings::default(),
                alert_after: NonZeroU32::new(2),
                build: Box::new(|| Err(dqstream_sdk::Error::Config("not built".into()))),
            }],
        }];
        let saved = |lane: u32, windows: usize| AlertCounter {
            lane,
            target: "a".into(),
            check: "x".into(),
            windows: (0..windows as u128).map(|position| (position, 1)).collect(),
        };
        let mut counters = vec![saved(0, MAX_WINDOWS)];
        counters.extend((1..1_000).map(|lane| saved(lane, 1)));

        let mut alerts = Alerts::default();
        alerts.restore(&targets, &[], counters);
        let each = MAX_TOTAL_WINDOWS / 1_000;
        let windows = &alerts.counters[&(0, 0)].windows;
        assert_eq!(windows.len(), each);
        assert_eq!(windows.back(), Some(&(MAX_WINDOWS as u128 - 1, 1)));
        assert!(windows.capacity() <= 2 * each);
    }

    /// Time per window counted when commits never arrive and every counter has filled its
    /// history, and when they do. Run it with
    /// `cargo test --release -p dqstream_processor -- --ignored history_speed --nocapture`.
    #[test]
    #[ignore = "a measurement, not a test"]
    fn history_speed() {
        const COUNTED: u32 = 100_000;

        /// Counts `COUNTED` windows, a lane after the other, after `filled` more of each.
        fn run(lanes: u32, committing: bool) -> f64 {
            let mut alerts = Alerts::default();
            let mut position = 0_u128;
            let filled = if committing { 0 } else { MAX_WINDOWS };
            for _ in 0..filled {
                for lane in 0..lanes {
                    alerts.count(lane, 0, position, position, Failed);
                }
                position += 1;
            }
            let rounds = COUNTED / lanes;
            let started = Instant::now();
            for _ in 0..rounds {
                for lane in 0..lanes {
                    std::hint::black_box(alerts.count(lane, 0, position, position, Failed));
                    if committing {
                        alerts.committed(lane, position);
                    }
                }
                position += 1;
            }
            started.elapsed().as_secs_f64() * 1e9 / f64::from(rounds * lanes)
        }

        for (lanes, committing, what) in [
            (1, false, "1 counter, no commits"),
            (60, false, "60 counters, no commits"),
            (60, true, "60 counters, commits"),
        ] {
            let mut nanos: Vec<f64> = (0..7).map(|_| run(lanes, committing)).collect();
            nanos.sort_by(f64::total_cmp);
            println!(
                "{what}: {:.0} ns per window (runs: {:.0} to {:.0})",
                nanos[3], nanos[0], nanos[6]
            );
        }
    }
}
