// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What every result has to say. A run with a wrong or missing result is void.

use crate::{records, schedule::Schedule};

/// When the engine closes a window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Window {
    /// After this many records.
    Count(u64),
    /// Before the first record this many milliseconds after the window's first one.
    Duration(u64),
}

/// The parts of a result that are checked.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Seen {
    /// Lane, counted over all topics.
    pub lane: u64,
    /// Number of the check, in the order given to [`Expectation::new`].
    pub check: usize,
    /// Position of the window's first record.
    pub first: u64,
    /// Position of its last record.
    pub last: u64,
    /// Records the result says the window holds.
    pub record_count: u64,
    /// Records the result says could not be read.
    pub malformed: u64,
    /// The value the result reports, if the check has one.
    pub observed: Option<f64>,
}

/// Follows the results of a run and refuses the first one that is wrong.
#[derive(Debug)]
pub(crate) struct Expectation {
    /// What is sent.
    schedule: Schedule,
    /// How windows close.
    window: Window,
    /// Every check: the number of its field, and its kind.
    checks: Vec<(usize, &'static str)>,
    /// Per lane and check, the position the next window has to start at.
    next: Vec<u64>,
    /// Per lane, how many of its records end up in a closed window.
    covered: Vec<u64>,
}

impl Expectation {
    /// The expectation for `schedule`, checked in windows of `window`.
    ///
    /// # Arguments
    ///
    /// * `schedule` - the records that are sent.
    /// * `window` - how the engine closes windows.
    /// * `checks` - every check, as the number of its field and its kind.
    pub(crate) fn new(
        schedule: Schedule,
        window: Window,
        checks: Vec<(usize, &'static str)>,
    ) -> Self {
        let lanes = schedule.lanes();
        let mut expectation = Self {
            schedule,
            window,
            checks,
            next: Vec::new(),
            covered: Vec::new(),
        };
        expectation.next = vec![0; index(lanes) * expectation.checks.len()];
        expectation.covered = (0..lanes)
            .map(|lane| {
                let mut first = 0;
                while let Some(last) = expectation.last_of(lane, first) {
                    first = last + 1;
                }
                first
            })
            .collect();
        expectation
    }

    /// Position of the last record of the window starting at `first`; `None` if it never closes.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    /// * `first` - position of the window's first record.
    fn last_of(&self, lane: u64, first: u64) -> Option<u64> {
        let records = self.schedule.in_lane(lane);
        match self.window {
            Window::Count(size) => (first + size <= records).then(|| first + size - 1),
            Window::Duration(length) => {
                if first >= records {
                    return None;
                }
                let due = |position| self.schedule.due(self.schedule.record_at(lane, position));
                let end = due(first) + length;
                // The first record that is too late for the window closes it.
                let (mut low, mut high) = (first + 1, records);
                while low < high {
                    let middle = low + (high - low) / 2;
                    if due(middle) >= end {
                        high = middle;
                    } else {
                        low = middle + 1;
                    }
                }
                (low < records).then(|| low - 1)
            }
        }
    }

    /// Takes in one result. `Ok(false)` is a repeat of one already seen.
    ///
    /// # Arguments
    ///
    /// * `seen` - what the result says.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with it.
    pub(crate) fn take(&mut self, seen: Seen) -> Result<bool, String> {
        let slot = index(seen.lane) * self.checks.len() + seen.check;
        let next = *self
            .next
            .get(slot)
            .ok_or_else(|| format!("a result of an unknown lane: {seen:?}"))?;
        if seen.first < next {
            return Ok(false);
        }
        if seen.first > next {
            return Err(format!(
                "the window from position {next} is missing: {seen:?}"
            ));
        }
        let last = self.last_of(seen.lane, seen.first);
        if last != Some(seen.last) {
            return Err(format!("expected the window to end at {last:?}: {seen:?}"));
        }
        let count = seen.last - seen.first + 1;
        if seen.record_count != count || seen.malformed != 0 {
            return Err(format!("expected {count} readable records: {seen:?}"));
        }
        let (field, kind) = self.checks[seen.check];
        if let Some(expected) = observed(kind, seen.lane, field, seen.first, seen.last)
            && seen
                .observed
                .is_none_or(|observed| (observed - expected).abs() > 1e-9)
        {
            return Err(format!("expected a {kind} of {expected}: {seen:?}"));
        }
        self.next[slot] = seen.last + 1;
        Ok(true)
    }

    /// Records that end up in a closed window, over all lanes.
    pub(crate) fn covered(&self) -> u64 {
        self.covered.iter().sum()
    }

    /// The lanes whose windows have not all arrived: lane, the position reached by the check that
    /// is furthest behind, and the position expected.
    pub(crate) fn behind(&self) -> Vec<(u64, u64, u64)> {
        (0..)
            .zip(self.next.chunks(self.checks.len()).zip(&self.covered))
            .filter_map(|(lane, (checks, &covered))| {
                let reached = checks.iter().copied().min().unwrap_or(0);
                (reached < covered).then_some((lane, reached, covered))
            })
            .collect()
    }

    /// Every expected window of every check has arrived.
    pub(crate) fn complete(&self) -> bool {
        self.next
            .chunks(self.checks.len())
            .zip(&self.covered)
            .all(|(checks, &covered)| checks.iter().all(|&next| next == covered))
    }
}

/// What a check has to observe on generated records; `None` if it reports no value, or one that
/// is not worked out here.
///
/// # Arguments
///
/// * `kind` - of the check.
/// * `lane` - the lane.
/// * `field` - number of the field.
/// * `first` - position of the window's first record.
/// * `last` - position of its last record.
fn observed(kind: &str, lane: u64, field: usize, first: u64, last: u64) -> Option<f64> {
    // Every generated text matches, and every record has the expected fields and types.
    if matches!(kind, "text_pattern" | "value_type" | "schema_drift") {
        return Some(0.0);
    }
    let count = last - first + 1;
    let nulls = records::nulls(lane, field, first, last);
    let share = |part: u64, whole: u64| crate::stats::float(part) / crate::stats::float(whole);
    match kind {
        "null_ratio" => Some(share(nulls, count)),
        "duplicate_ratio" => {
            let values = count - nulls;
            let distinct = records::distinct(lane, field, first, last);
            (values > 0).then(|| share(values - distinct, values))
        }
        _ => None,
    }
}

/// A lane number as an index.
///
/// # Arguments
///
/// * `lane` - a lane number, far below the range of `usize`.
fn index(lane: u64) -> usize {
    usize::try_from(lane).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::{Expectation, Seen, Window};
    use crate::{
        records,
        schedule::{Phase, Schedule},
    };

    fn expectation(window: Window) -> Expectation {
        let phases = vec![Phase {
            seconds: 10,
            rate: 100,
        }];
        Expectation::new(
            Schedule::new(phases, 2, false),
            window,
            vec![(0, "null_ratio")],
        )
    }

    #[expect(clippy::cast_precision_loss, reason = "a few hundred records")]
    fn right(lane: u64, first: u64, last: u64) -> Seen {
        let count = last - first + 1;
        Seen {
            lane,
            check: 0,
            first,
            last,
            record_count: count,
            malformed: 0,
            observed: Some(records::nulls(lane, 0, first, last) as f64 / count as f64),
        }
    }

    #[test]
    fn accepts_windows_in_order_and_their_repeats() {
        let mut expectation = expectation(Window::Count(200));
        assert_eq!(expectation.covered(), 800);
        for lane in 0..2 {
            assert_eq!(expectation.take(right(lane, 0, 199)), Ok(true));
            assert_eq!(expectation.take(right(lane, 0, 199)), Ok(false));
            assert!(!expectation.complete());
            assert_eq!(expectation.take(right(lane, 200, 399)), Ok(true));
        }
        assert!(expectation.complete());
    }

    #[test]
    fn refuses_a_gap_and_a_wrong_value() {
        let mut expectation = expectation(Window::Count(200));
        assert!(expectation.take(right(0, 200, 399)).is_err());
        let wrong = Seen {
            observed: Some(0.5),
            ..right(0, 0, 199)
        };
        assert!(expectation.take(wrong).is_err());
    }

    #[test]
    fn waits_for_every_check_and_compares_what_it_observed() {
        let phases = vec![Phase {
            seconds: 1,
            rate: 100,
        }];
        let checks = vec![(0, "null_ratio"), (0, "duplicate_ratio")];
        let mut expectation =
            Expectation::new(Schedule::new(phases, 1, false), Window::Count(100), checks);
        expectation.take(right(0, 0, 99)).expect("the right window");
        assert!(!expectation.complete());
        // 100 different numbers of which 5 are null.
        let duplicates = |observed| Seen {
            check: 1,
            observed,
            ..right(0, 0, 99)
        };
        assert!(expectation.take(duplicates(None)).is_err());
        assert!(expectation.take(duplicates(Some(0.05))).is_err());
        assert_eq!(expectation.take(duplicates(Some(0.0))), Ok(true));
        assert!(expectation.complete());
    }

    #[test]
    fn ends_a_time_window_before_the_first_late_record() {
        // Each lane gets a record every 20 ms.
        let mut expectation = expectation(Window::Duration(1000));
        assert_eq!(expectation.take(right(0, 0, 49)), Ok(true));
        assert_eq!(expectation.take(right(1, 0, 49)), Ok(true));
        // The last second of a lane stays open.
        assert_eq!(expectation.covered(), 900);
    }

    #[test]
    fn names_the_lanes_that_are_not_finished() {
        let mut expectation = expectation(Window::Count(100));
        assert_eq!(expectation.behind(), [(0, 0, 500), (1, 0, 500)]);
        expectation.take(right(0, 0, 99)).expect("the right window");
        assert_eq!(expectation.behind(), [(0, 100, 500), (1, 0, 500)]);
    }
}
