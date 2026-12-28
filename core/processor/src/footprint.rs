// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! How much memory a processor can hold, worked out from its settings, for the memory budget.
//!
//! It is an estimate of the most, not a limit: nothing here makes the processor keep to it. It
//! covers what is held for each lane (the states of the checks, as far as they say, and the listed
//! records), the alert counters and one batch of results. It does not cover what one record takes
//! while it is read, such as the text of an escaped string, nor what the allocator adds.

use std::mem::size_of;

use dqstream_sdk::{CheckResult, Error, Violation};

use crate::{
    MAX_VALUE_BYTES, alerts,
    violations::{Judge, Judged},
    window::{Configured, FieldCounts, Lane, RecordSpec},
};

/// What a result takes, the listed records not included: its names, ID, times, message and
/// details. An allowance, which the memory test of the binary holds against the built-in checks.
const RESULT_BYTES: usize = 4096;

/// What the details of a result take for each field of a record, whose missing, null and composite
/// values are told apart. Most of it is the room of a map; those of a single field are in
/// [`RESULT_BYTES`].
const EXTRACTION_BYTES: usize = 1024;

/// What the details of a check that compares the keys of an object can take, as a multiple of what
/// the check holds: a result can repeat every name with a number, and a map takes more room for
/// them than the check does.
const NAMES_FACTOR: usize = 3;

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
    /// Bytes of the results that one window gives, the listed records not included.
    results: usize,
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
    /// Starts with no check.
    ///
    /// # Arguments
    ///
    /// * `records` - most records of a window, at least 1.
    /// * `batch` - most records read before the completed windows are taken.
    pub(crate) fn new(records: u64, batch: u64) -> Self {
        Self {
            // Twice the structure, for the room a map keeps free.
            lane: 2 * size_of::<Lane>(),
            listed: Vec::new(),
            results: 0,
            counting: 0,
            records,
            batch,
            unknown: Vec::new(),
        }
    }

    /// Adds the checks of a record.
    ///
    /// # Arguments
    ///
    /// * `record` - its fields and checks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a check cannot be built.
    pub(crate) fn add_record(&mut self, record: &RecordSpec) -> Result<(), Error> {
        let fields = record.fields.len();
        self.add(record.checks.iter(), fields, fields * EXTRACTION_BYTES)
    }

    /// Adds what the settings of some checks decide.
    ///
    /// # Arguments
    ///
    /// * `specs` - the checks; an instance of each is built, one after the other.
    /// * `fields` - how many fields they are given.
    /// * `extraction` - what the details of each result take beyond the usual, in bytes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a check cannot be built.
    pub(crate) fn add<'a, C: Judged + ?Sized + 'a>(
        &mut self,
        specs: impl Iterator<Item = &'a Configured<C>>,
        fields: usize,
        extraction: usize,
    ) -> Result<(), Error> {
        let records = self.records;
        // Twice, for the room vectors keep free.
        self.lane = self
            .lane
            .saturating_add(2 * fields * size_of::<FieldCounts>());
        for spec in specs {
            self.results = self.results.saturating_add(RESULT_BYTES + extraction);
            self.lane = self.lane.saturating_add(2 * size_of::<Judge<C>>());
            let check = (spec.build)()?;
            match check.holds(records) {
                Some(bytes) => {
                    self.lane = self.lane.saturating_add(bytes);
                    if check.object().is_some() {
                        self.results = self.results.saturating_add(NAMES_FACTOR * bytes);
                    }
                }
                None => {
                    if !self.unknown.contains(&spec.kind) {
                        self.unknown.push(spec.kind.clone());
                    }
                }
            }
            self.counting += usize::from(spec.alert_after.is_some());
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
                self.lane = self
                    .lane
                    .saturating_add(most.next_power_of_two().max(4) * bytes * 3 / 2);
                self.listed.push(Listed { most, bytes });
            }
        }
        Ok(())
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
        let mut bytes = windows.saturating_mul(self.results as u64);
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
