// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! How far the distribution of a numeric field in a window has drifted from a baseline, as the
//! population stability index (PSI).
//!
//! The check keeps one counter per bin of the baseline, allocated once; a record costs a search
//! among the cut points and an addition. The baseline itself is read once and shared by every lane.

use std::path::PathBuf;
use std::sync::Arc;

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status};
use serde::Deserialize;

use crate::baseline::{Baselines, NumericBins};

/// Bins named in `details.top_bins`: those that add the most to the index.
const TOP_BINS: usize = 3;

/// Settings of a `kind: psi_drift` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PsiDriftSettings {
    /// The baseline file, relative to the working directory or absolute.
    pub baseline: PathBuf,
    /// Which distribution of the file to compare with: a key of its `fields`.
    pub baseline_field: String,
    /// The largest index that still passes; above it the window fails with `warning`.
    pub max_psi: f64,
    /// Above this index a failed window is `critical`; at least `max_psi`.
    pub critical_psi: Option<f64>,
    /// Fewest numeric values a window needs for a verdict; 100 if not set.
    #[serde(default = "default_min_samples")]
    pub min_samples: u64,
}

impl PsiDriftSettings {
    /// Checks the limits, without reading the baseline.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `max_psi` is not a positive finite number, `critical_psi` is
    /// not a finite number at least `max_psi`, or `min_samples` is zero.
    pub fn validate(&self) -> Result<(), Error> {
        let max = self.max_psi;
        if !(max.is_finite() && max > 0.0) {
            return Err(Error::Config(format!(
                "max_psi must be a positive finite number, not {max}"
            )));
        }
        if let Some(critical) = self.critical_psi
            && !(critical.is_finite() && critical >= max)
        {
            return Err(Error::Config(format!(
                "critical_psi must be a finite number at least max_psi ({max}), not {critical}"
            )));
        }
        if self.min_samples == 0 {
            return Err(Error::Config("min_samples must be at least 1".into()));
        }
        Ok(())
    }
}

/// The `min_samples` of a check that does not set it.
fn default_min_samples() -> u64 {
    100
}

/// Compares the numeric values of each window with the distribution of a baseline.
#[derive(Debug)]
pub struct PsiDrift {
    /// The baseline distribution, shared with the other lanes.
    bins: Arc<NumericBins>,
    /// Numeric values of the current window in each bin.
    counts: Box<[u64]>,
    /// Numeric values of the current window.
    samples: u64,
    /// Values of the current window that were not numbers.
    ignored: u64,
    /// The largest index that passes.
    max: f64,
    /// Above this index a failure is critical.
    critical: Option<f64>,
    /// Fewest numeric values for a verdict.
    min_samples: u64,
}

impl PsiDrift {
    /// Checks the settings and takes the distribution from the baseline.
    ///
    /// # Arguments
    ///
    /// * `settings` - the limits, and which baseline to compare with.
    /// * `baselines` - files already read; the baseline is read now if it is not among them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a limit is not a positive finite number, `critical_psi` is below
    /// `max_psi`, `min_samples` is zero, or the baseline cannot be read or lacks the field.
    pub(crate) fn new(settings: &PsiDriftSettings, baselines: &Baselines) -> Result<Self, Error> {
        settings.validate()?;
        let bins = baselines
            .get(&settings.baseline)?
            .numeric(&settings.baseline_field)
            .map_err(|reason| {
                Error::Config(format!(
                    "baseline '{}': {reason}",
                    settings.baseline.display()
                ))
            })?;
        Ok(Self {
            counts: vec![0; bins.len()].into_boxed_slice(),
            bins,
            samples: 0,
            ignored: 0,
            max: settings.max_psi,
            critical: settings.critical_psi,
            min_samples: settings.min_samples,
        })
    }
}

impl Check for PsiDrift {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        match observation.value.as_f64() {
            Some(value) if !value.is_nan() => {
                self.counts[self.bins.bin(value)] += 1;
                self.samples += 1;
            }
            _ => self.ignored += 1,
        }
        RecordVerdict::Pass
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        // The counts of this instance, and the edges and expected shares of the baseline, which
        // instances share: counted for each, which is more than is held.
        let bins = self.counts.len();
        Some(std::mem::size_of::<Self>() + 4 * (bins + 1) * std::mem::size_of::<u64>())
    }

    fn finish(&mut self) -> Outcome {
        let samples = std::mem::take(&mut self.samples);
        let ignored = std::mem::take(&mut self.ignored);
        let mut details = serde_json::Map::new();
        details.insert("samples".into(), samples.into());
        details.insert("ignored".into(), ignored.into());

        if samples < self.min_samples {
            self.counts.fill(0);
            return Outcome {
                status: Status::Error,
                severity: Severity::Info,
                observed: None,
                threshold: Some(self.max),
                message: format!(
                    "{samples} numeric values are fewer than the {} needed for a verdict",
                    self.min_samples
                ),
                details,
            };
        }

        let mut top = [(0_usize, 0.0_f64); TOP_BINS];
        let psi = self.bins.psi(&self.counts, samples, |bin, part| {
            if let Some(at) = top.iter().position(|(_, kept)| part > *kept) {
                top.copy_within(at..TOP_BINS - 1, at + 1);
                top[at] = (bin, part);
            }
        });
        self.counts.fill(0);

        let top_bins = top
            .iter()
            .filter(|(_, part)| *part > 0.0)
            .map(|(bin, part)| {
                let (lower, upper) = self.bins.range(*bin);
                serde_json::json!({ "bin": bin, "lower": lower, "upper": upper, "psi": part })
            })
            .collect();
        details.insert("top_bins".into(), serde_json::Value::Array(top_bins));

        let (status, severity, message) = match self.critical {
            _ if psi <= self.max => (
                Status::Passed,
                Severity::Info,
                format!("PSI {psi:.4} is within {}", self.max),
            ),
            Some(critical) if psi > critical => (
                Status::Failed,
                Severity::Critical,
                format!("PSI {psi:.4} is above the critical {critical}"),
            ),
            _ => (
                Status::Failed,
                Severity::Warning,
                format!("PSI {psi:.4} is above {}", self.max),
            ),
        };
        Outcome {
            status,
            severity,
            observed: Some(psi),
            threshold: Some(self.max),
            message,
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use dqstream_sdk::{
        Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value,
    };
    use serde_json::json;

    use super::{PsiDrift, PsiDriftSettings};
    use crate::{baseline::Baselines, test_dir::TestDir};

    /// A baseline whose `amount` has four bins of a quarter each: below 10, 10 to 20, 20 to 30,
    /// and from 30.
    fn baseline(directory: &TestDir) -> PathBuf {
        let path = directory.path("baseline.json");
        let content = json!({
            "schema_version": 1,
            "kind": "dqstream.baseline",
            "fields": {
                "amount": { "type": "numeric", "edges": [10, 20, 30], "counts": [25, 25, 25, 25] }
            }
        });
        std::fs::write(&path, content.to_string()).expect("a file");
        path
    }

    fn settings(path: PathBuf) -> PsiDriftSettings {
        PsiDriftSettings {
            baseline: path,
            baseline_field: "amount".into(),
            max_psi: 0.1,
            critical_psi: Some(0.25),
            min_samples: 4,
        }
    }

    fn window(check: &mut PsiDrift, values: &[Value<'_>]) -> Outcome {
        for (position, value) in (0..).zip(values) {
            assert_eq!(
                check.observe(Observation::new(position, *value)),
                RecordVerdict::Pass
            );
        }
        check.finish()
    }

    /// `n` values in each bin, in the order of the bins.
    fn spread(per_bin: [usize; 4]) -> Vec<Value<'static>> {
        [5.0, 10.0, 25.0, 30.0]
            .into_iter()
            .zip(per_bin)
            .flat_map(|(value, n)| std::iter::repeat_n(Value::Number(value), n))
            .collect()
    }

    #[test]
    fn psi_drift_passes_a_window_shaped_like_the_baseline() {
        let directory = TestDir::new("psi-same");
        let mut check = PsiDrift::new(&settings(baseline(&directory)), &Baselines::default())
            .expect("valid settings");

        let outcome = window(&mut check, &spread([10, 10, 10, 10]));

        assert_eq!(outcome.status, Status::Passed);
        assert_eq!(outcome.severity, Severity::Info);
        assert_eq!(outcome.observed, Some(0.0));
        assert_eq!(outcome.threshold, Some(0.1));
        assert_eq!(outcome.details["samples"], 40);
        assert_eq!(outcome.details["top_bins"], json!([]));
    }

    #[test]
    fn psi_drift_grades_a_drift_by_its_limits() {
        let directory = TestDir::new("psi-grades");
        let mut check = PsiDrift::new(&settings(baseline(&directory)), &Baselines::default())
            .expect("valid settings");

        // Shares 0.1, 0.2, 0.3, 0.4: an index of about 0.2282.
        let warning = window(&mut check, &spread([10, 20, 30, 40]));
        assert_eq!(
            (warning.status, warning.severity),
            (Status::Failed, Severity::Warning)
        );
        let psi = warning.observed.expect("an index");
        assert!((psi - 0.228_2).abs() < 1e-4, "{psi}");
        assert_eq!(warning.details["top_bins"][0]["bin"], 0);
        assert_eq!(warning.details["top_bins"][0]["lower"], json!(null));
        assert_eq!(warning.details["top_bins"][0]["upper"], json!(10.0));
        assert_eq!(
            warning.details["top_bins"].as_array().map(Vec::len),
            Some(3)
        );

        let critical = window(&mut check, &spread([0, 0, 0, 40]));
        assert_eq!(
            (critical.status, critical.severity),
            (Status::Failed, Severity::Critical)
        );
        assert!(
            critical.message.contains("critical"),
            "{}",
            critical.message
        );
    }

    #[test]
    fn psi_drift_is_only_a_warning_without_a_critical_limit() {
        let directory = TestDir::new("psi-no-critical");
        let mut no_critical = settings(baseline(&directory));
        no_critical.critical_psi = None;
        let mut check = PsiDrift::new(&no_critical, &Baselines::default()).expect("valid settings");

        let outcome = window(&mut check, &spread([0, 0, 0, 40]));

        assert_eq!(outcome.severity, Severity::Warning);
    }

    #[test]
    fn psi_drift_gives_no_verdict_on_too_few_values_and_ignores_other_values() {
        let directory = TestDir::new("psi-few");
        let mut check = PsiDrift::new(&settings(baseline(&directory)), &Baselines::default())
            .expect("valid settings");
        let mut values = spread([0, 0, 0, 3]);
        values.extend([
            Value::Missing,
            Value::Null,
            Value::Text("12"),
            Value::Bool(true),
            Value::Composite,
            Value::Number(f64::NAN),
        ]);

        let few = window(&mut check, &values);

        assert_eq!((few.status, few.severity), (Status::Error, Severity::Info));
        assert_eq!(few.observed, None);
        assert_eq!(few.details["samples"], 3);
        assert_eq!(few.details["ignored"], 6);
        // Nothing of the short window is left in the next one.
        let next = window(&mut check, &spread([1, 1, 1, 1]));
        assert_eq!(next.status, Status::Passed, "{}", next.message);
        assert_eq!(next.details["ignored"], 0);
    }

    #[test]
    fn psi_drift_starts_every_window_empty() {
        let directory = TestDir::new("psi-reset");
        let mut check = PsiDrift::new(&settings(baseline(&directory)), &Baselines::default())
            .expect("valid settings");

        let drifted = window(&mut check, &spread([0, 0, 0, 40]));
        let after = window(&mut check, &spread([10, 10, 10, 10]));

        assert_eq!(drifted.status, Status::Failed);
        assert_eq!(after.observed, Some(0.0));
    }

    #[test]
    fn psi_drift_refuses_settings_it_cannot_work_with() {
        let directory = TestDir::new("psi-refuses");
        let path = baseline(&directory);
        let refused = [
            (
                PsiDriftSettings {
                    max_psi: 0.0,
                    ..settings(path.clone())
                },
                "max_psi",
            ),
            (
                PsiDriftSettings {
                    max_psi: f64::INFINITY,
                    ..settings(path.clone())
                },
                "max_psi",
            ),
            (
                PsiDriftSettings {
                    critical_psi: Some(0.05),
                    ..settings(path.clone())
                },
                "critical_psi",
            ),
            (
                PsiDriftSettings {
                    min_samples: 0,
                    ..settings(path.clone())
                },
                "min_samples",
            ),
            (
                PsiDriftSettings {
                    baseline_field: "price".into(),
                    ..settings(path)
                },
                "has no field 'price'",
            ),
            (settings(directory.path("missing.json")), "cannot be read"),
        ];
        for (refused, reason) in refused {
            let Err(Error::Config(message)) = PsiDrift::new(&refused, &Baselines::default()) else {
                panic!("accepted: {refused:?}");
            };
            assert!(message.contains(reason), "{reason}: {message}");
        }
    }
}
