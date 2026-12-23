// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of records that could not be read, for example because they are not valid JSON.
//!
//! It asks for no field: what it judges is the record itself.

use dqstream_sdk::{
    Error, Outcome, RecordCheck, RecordObservation, RecordVerdict, Severity, Status,
};
use serde::Deserialize;

/// Settings of a `kind: unreadable_ratio` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnreadableRatioSettings {
    /// The largest share that still passes, from 0 to 1.
    pub max_unreadable_ratio: f64,
}

/// Counts how many records could not be read.
#[derive(Debug)]
pub struct UnreadableRatio {
    /// Largest share of unreadable records that passes.
    max: f64,
    /// Records of the current window, read or not.
    seen: u64,
    /// How many of them could not be read.
    unreadable: u64,
}

impl UnreadableRatio {
    /// Takes the threshold from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the largest ratio that passes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `max_unreadable_ratio` is not between 0 and 1.
    pub fn new(settings: &UnreadableRatioSettings) -> Result<Self, Error> {
        let max = settings.max_unreadable_ratio;
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_unreadable_ratio must be between 0 and 1, not {max}"
            )));
        }
        Ok(Self {
            max,
            seen: 0,
            unreadable: 0,
        })
    }
}

impl RecordCheck for UnreadableRatio {
    fn observe(&mut self, _observation: RecordObservation<'_>) -> RecordVerdict {
        self.seen += 1;
        RecordVerdict::Pass
    }

    fn unreadable(&mut self, _position: u128) -> RecordVerdict {
        self.seen += 1;
        self.unreadable += 1;
        RecordVerdict::Violation
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        Some(size_of::<Self>())
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let seen = std::mem::take(&mut self.seen);
        let unreadable = std::mem::take(&mut self.unreadable);
        let max = self.max;
        // The engine closes no window without a record.
        let ratio = unreadable as f64 / seen.max(1) as f64;
        let (status, severity, relation) = if ratio <= max {
            (Status::Passed, Severity::Info, "within")
        } else {
            (Status::Failed, Severity::Warning, "above")
        };
        Outcome {
            status,
            severity,
            observed: Some(ratio),
            threshold: Some(max),
            message: format!("unreadable ratio {ratio:.4} is {relation} {max}"),
            details: serde_json::Map::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{RecordCheck, RecordObservation, RecordVerdict, Status};

    use super::{UnreadableRatio, UnreadableRatioSettings};

    fn check(max_unreadable_ratio: f64) -> UnreadableRatio {
        UnreadableRatio::new(&UnreadableRatioSettings {
            max_unreadable_ratio,
        })
        .expect("valid settings")
    }

    /// One window with this many records of each kind.
    fn window(check: &mut UnreadableRatio, read: u32, unreadable: u32) -> (Status, Option<f64>) {
        for _ in 0..read {
            let verdict = check.observe(RecordObservation::new(0, &[]));
            assert_eq!(verdict, RecordVerdict::Pass);
        }
        for _ in 0..unreadable {
            assert_eq!(check.unreadable(0), RecordVerdict::Violation);
        }
        let outcome = check.finish();
        (outcome.status, outcome.observed)
    }

    #[test]
    fn passes_at_the_threshold_and_fails_above_it() {
        let mut check = check(0.25);
        assert_eq!(window(&mut check, 3, 1), (Status::Passed, Some(0.25)));
        assert_eq!(window(&mut check, 1, 1), (Status::Failed, Some(0.5)));
        assert_eq!(window(&mut check, 4, 0), (Status::Passed, Some(0.0)));
    }

    #[test]
    fn decides_when_no_record_could_be_read() {
        assert_eq!(window(&mut check(0.5), 0, 3), (Status::Failed, Some(1.0)));
        assert_eq!(window(&mut check(1.0), 0, 3), (Status::Passed, Some(1.0)));
    }

    #[test]
    fn rejects_a_ratio_outside_zero_to_one() {
        for max_unreadable_ratio in [-0.1, 1.1, f64::NAN] {
            let settings = UnreadableRatioSettings {
                max_unreadable_ratio,
            };
            assert!(UnreadableRatio::new(&settings).is_err());
        }
    }
}
