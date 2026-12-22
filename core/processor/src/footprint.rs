// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! How much memory a processor can hold, worked out from its settings, for the memory budget.
//!
//! It is an estimate of the most, not a limit: nothing here makes the processor keep to it. It
//! covers what is held for each lane (the states of the checks, as far as they say, and the listed
//! records), the alert counters and one batch of results. It does not cover what one record takes
//! while it is read, such as the text of an escaped string, nor what the allocator adds.

use std::mem::size_of;

use dqstream_sdk::{CheckResult, Violation};

use crate::{
    MAX_VALUE_BYTES, TargetSpec, alerts,
    violations::Judge,
    window::{FieldCounts, Lane},
};

/// What a result takes, the listed records not included: its names, ID, times, message and
/// details. An allowance, which the memory test of the binary holds against the built-in checks.
const RESULT_BYTES: usize = 4096;

const _: () = assert!(size_of::<CheckResult>() < RESULT_BYTES / 2);

/// The listed records of one check.
#[derive(Debug, Clone, Copy)]
struct Listed {
    /// Most records of one window that are listed.
    most: usize,
    /// Bytes of one of them, its value included.
    bytes: usize,
}

/// What a processor can hold, see [`Processor::footprint`](crate::Processor::footprint).
#[derive(Debug)]
pub struct Footprint {
    /// Bytes of the open window of one lane.
    lane: usize,
    /// The checks that list records.
    listed: Vec<Listed>,
    /// Results that one window gives.
    checks: usize,
    /// Checks of those that alert after several windows.
    counting: usize,
    /// Most records of a window.
    records: u64,
    /// Most records read before the completed windows are taken.
    batch: u64,
    /// Kinds of check that do not say what they hold.
    unknown: Vec<String>,
}

impl Footprint {
    /// Adds up what the settings decide.
    ///
    /// # Arguments
    ///
    /// * `targets` - the fields.
    /// * `judges` - one instance of every check, in the order of the fields.
    /// * `records` - most records of a window, at least 1.
    /// * `batch` - most records read before the completed windows are taken.
    pub(crate) fn new(targets: &[TargetSpec], judges: &[Judge], records: u64, batch: u64) -> Self {
        let specs = targets.iter().flat_map(|target| &target.checks);
        // Twice the structures, for the room a map and its vectors keep free.
        let mut lane = 2
            * (size_of::<Lane>()
                + targets.len() * size_of::<FieldCounts>()
                + std::mem::size_of_val(judges));
        let mut listed = Vec::new();
        let mut counting = 0;
        let mut unknown = Vec::new();
        for (spec, judge) in specs.zip(judges) {
            match judge.memory_bound(records) {
                Some(bytes) => lane = lane.saturating_add(bytes),
                None => {
                    if !unknown.contains(&spec.kind) {
                        unknown.push(spec.kind.clone());
                    }
                }
            }
            counting += usize::from(spec.alert_after.is_some());
            let most = usize::try_from(records).map_or(spec.violations.max_records, |records| {
                records.min(spec.violations.max_records)
            });
            if most > 0 {
                let value = if spec.violations.include_values {
                    MAX_VALUE_BYTES
                } else {
                    0
                };
                let bytes = size_of::<Violation>() + value;
                // The list doubles as it grows, and the old one is held while it is copied.
                lane = lane.saturating_add(most.next_power_of_two().max(4) * bytes * 3 / 2);
                listed.push(Listed { most, bytes });
            }
        }
        Self {
            lane,
            listed,
            checks: judges.len(),
            counting,
            records,
            batch,
            unknown,
        }
    }

    /// Kinds of check that do not say what they hold, so that their state is not counted.
    #[must_use]
    pub fn unknown_checks(&self) -> &[String] {
        &self.unknown
    }

    /// Bytes of the open windows of `lanes` lanes and of their alert counters.
    ///
    /// # Arguments
    ///
    /// * `lanes` - how many lanes are read.
    #[must_use]
    pub fn open_windows(&self, lanes: usize) -> u64 {
        let bytes = lanes
            .saturating_mul(self.lane)
            .saturating_add(alerts::memory_bound(lanes.saturating_mul(self.counting)));
        bytes as u64
    }

    /// Bytes of the results of the windows that one batch of records can complete, going by
    /// their record count: one window of every lane, and those the batch fills by itself. Windows
    /// that `window_duration` closes early can be more.
    ///
    /// # Arguments
    ///
    /// * `lanes` - how many lanes are read.
    #[must_use]
    pub fn results(&self, lanes: usize) -> u64 {
        let lanes = lanes as u64;
        let windows = lanes.saturating_add(self.batch / self.records);
        let mut bytes = windows
            .saturating_mul(self.checks as u64)
            .saturating_mul(RESULT_BYTES as u64);
        for listed in &self.listed {
            let most = listed.most as u64;
            // No more records are listed than the windows hold.
            let records = windows
                .saturating_mul(most)
                .min(self.batch.saturating_add(lanes.saturating_mul(most)));
            // Twice, for the room a list keeps to grow.
            bytes = bytes.saturating_add(records.saturating_mul(2 * listed.bytes as u64));
        }
        bytes
    }
}
