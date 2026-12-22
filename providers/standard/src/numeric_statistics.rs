// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The minimum, maximum, mean, sum and population standard deviation of numeric window values.

use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status};
use serde::Deserialize;

/// Settings of a `kind: numeric_statistics` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumericStatisticsSettings {
    /// Inclusive lower limit for the window's minimum.
    pub minimum_lower: Option<f64>,
    /// Inclusive upper limit for the window's minimum.
    pub minimum_upper: Option<f64>,
    /// Inclusive lower limit for the window's maximum.
    pub maximum_lower: Option<f64>,
    /// Inclusive upper limit for the window's maximum.
    pub maximum_upper: Option<f64>,
    /// Inclusive lower limit for the window's mean.
    pub mean_lower: Option<f64>,
    /// Inclusive upper limit for the window's mean.
    pub mean_upper: Option<f64>,
    /// Inclusive lower limit for the window's sum.
    pub sum_lower: Option<f64>,
    /// Inclusive upper limit for the window's sum.
    pub sum_upper: Option<f64>,
    /// Inclusive lower limit for the window's population standard deviation.
    pub standard_deviation_lower: Option<f64>,
    /// Inclusive upper limit for the window's population standard deviation.
    pub standard_deviation_upper: Option<f64>,
}

/// A pair of inclusive limits for one statistic.
#[derive(Debug, Default, Clone, Copy)]
struct Bounds {
    /// The least allowed statistic, if configured.
    lower: Option<f64>,
    /// The most allowed statistic, if configured.
    upper: Option<f64>,
}

/// Constant-size aggregates of the numeric values in one window.
#[derive(Debug, Default)]
struct WindowStatistics {
    /// Numeric values in the window.
    count: u64,
    /// Smallest numeric value in the window.
    minimum: f64,
    /// Largest numeric value in the window.
    maximum: f64,
    /// Running arithmetic mean.
    mean: f64,
    /// Sum of the numeric values.
    sum: f64,
    /// Sum of squared deviations from the mean, updated with Welford's method.
    squared_deviations: f64,
    /// An input or calculation produced a non-finite statistic.
    non_finite: bool,
}

/// Checks configured limits against statistics of the current window.
#[derive(Debug)]
pub struct NumericStatistics {
    /// Bounds for minimum, maximum, mean, sum and population standard deviation, in that order.
    bounds: [Bounds; 5],
    /// Constant-size statistics of the current window.
    statistics: WindowStatistics,
}

impl NumericStatistics {
    /// Takes the configured lower and upper limits for each statistic.
    ///
    /// # Arguments
    ///
    /// * `settings` - at least one finite statistic limit, with each lower limit at most its upper.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if no limit is set, a limit is not finite, a lower limit exceeds
    /// its upper limit, or a standard-deviation limit is negative.
    pub fn new(settings: &NumericStatisticsSettings) -> Result<Self, Error> {
        let configured = [
            (
                "minimum",
                Bounds {
                    lower: settings.minimum_lower,
                    upper: settings.minimum_upper,
                },
            ),
            (
                "maximum",
                Bounds {
                    lower: settings.maximum_lower,
                    upper: settings.maximum_upper,
                },
            ),
            (
                "mean",
                Bounds {
                    lower: settings.mean_lower,
                    upper: settings.mean_upper,
                },
            ),
            (
                "sum",
                Bounds {
                    lower: settings.sum_lower,
                    upper: settings.sum_upper,
                },
            ),
            (
                "standard_deviation",
                Bounds {
                    lower: settings.standard_deviation_lower,
                    upper: settings.standard_deviation_upper,
                },
            ),
        ];
        if configured
            .iter()
            .all(|(_, bounds)| bounds.lower.is_none() && bounds.upper.is_none())
        {
            return Err(Error::Config(
                "at least one numeric statistics limit must be set".into(),
            ));
        }
        for (statistic, bounds) in &configured {
            if bounds.lower.is_some_and(|limit| !limit.is_finite()) {
                return Err(Error::Config(format!("{statistic}_lower must be finite")));
            }
            if bounds.upper.is_some_and(|limit| !limit.is_finite()) {
                return Err(Error::Config(format!("{statistic}_upper must be finite")));
            }
            if bounds
                .lower
                .zip(bounds.upper)
                .is_some_and(|(lower, upper)| lower > upper)
            {
                return Err(Error::Config(format!(
                    "{statistic}_lower must not exceed {statistic}_upper"
                )));
            }
            if *statistic == "standard_deviation"
                && [bounds.lower, bounds.upper]
                    .into_iter()
                    .flatten()
                    .any(|limit| limit < 0.0)
            {
                return Err(Error::Config(
                    "standard_deviation limits must not be negative".into(),
                ));
            }
        }

        Ok(Self {
            bounds: configured.map(|(_, bounds)| bounds),
            statistics: WindowStatistics::default(),
        })
    }
}

impl Check for NumericStatistics {
    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        let Some(value) = observation.value.as_f64() else {
            return RecordVerdict::Pass;
        };

        self.statistics.count += 1;
        if self.statistics.non_finite {
            return RecordVerdict::Pass;
        }
        if !value.is_finite() {
            self.statistics.non_finite = true;
            return RecordVerdict::Pass;
        }
        if self.statistics.count == 1 {
            self.statistics.minimum = value;
            self.statistics.maximum = value;
            self.statistics.mean = value;
            self.statistics.sum = value;
            return RecordVerdict::Pass;
        }

        let delta = value - self.statistics.mean;
        self.statistics.mean += delta / self.statistics.count as f64;
        self.statistics.squared_deviations += delta * (value - self.statistics.mean);
        self.statistics.sum += value;
        self.statistics.minimum = self.statistics.minimum.min(value);
        self.statistics.maximum = self.statistics.maximum.max(value);
        if [
            self.statistics.mean,
            self.statistics.squared_deviations,
            self.statistics.sum,
        ]
        .iter()
        .any(|statistic| !statistic.is_finite())
        {
            self.statistics.non_finite = true;
        }
        RecordVerdict::Pass
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        Some(std::mem::size_of::<Self>())
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let statistics = std::mem::take(&mut self.statistics);
        let (status, severity, message, details) = if statistics.non_finite {
            (
                Status::Error,
                Severity::Critical,
                "numeric statistics could not be represented as finite numbers".to_string(),
                serde_json::Map::new(),
            )
        } else if statistics.count == 0 {
            (
                Status::Error,
                Severity::Critical,
                "the window had no numeric value".to_string(),
                serde_json::Map::new(),
            )
        } else {
            let standard_deviation = (statistics.squared_deviations / statistics.count as f64)
                .max(0.0)
                .sqrt();
            let values = [
                statistics.minimum,
                statistics.maximum,
                statistics.mean,
                statistics.sum,
                standard_deviation,
            ];
            let outside_limits = ["minimum", "maximum", "mean", "sum", "standard_deviation"]
                .into_iter()
                .zip(values)
                .zip(self.bounds)
                .filter(|((_, value), bounds)| {
                    bounds.lower.is_some_and(|lower| *value < lower)
                        || bounds.upper.is_some_and(|upper| *value > upper)
                })
                .map(|((name, _), _)| serde_json::Value::String(name.to_string()))
                .collect::<Vec<_>>();
            let failed = !outside_limits.is_empty();
            let mut details = serde_json::Map::new();
            details.insert("count".to_string(), statistics.count.into());
            details.insert(
                "outside_limits".to_string(),
                serde_json::Value::Array(outside_limits),
            );
            if failed {
                (
                    Status::Failed,
                    Severity::Warning,
                    "numeric statistics are outside configured limits".to_string(),
                    details,
                )
            } else {
                (
                    Status::Passed,
                    Severity::Info,
                    "numeric statistics are within configured limits".to_string(),
                    details,
                )
            }
        };
        Outcome {
            status,
            severity,
            observed: None,
            threshold: None,
            message,
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{Check, Error, Observation, Outcome, RecordVerdict, Status, Value};

    use super::{NumericStatistics, NumericStatisticsSettings};

    fn no_limits() -> NumericStatisticsSettings {
        NumericStatisticsSettings {
            minimum_lower: None,
            minimum_upper: None,
            maximum_lower: None,
            maximum_upper: None,
            mean_lower: None,
            mean_upper: None,
            sum_lower: None,
            sum_upper: None,
            standard_deviation_lower: None,
            standard_deviation_upper: None,
        }
    }

    fn window(check: &mut NumericStatistics, values: &[Value<'_>]) -> Outcome {
        for (position, value) in (0..).zip(values) {
            check.observe(Observation::new(position, *value));
        }
        check.finish()
    }

    /// The statistics of `values`, computed naively in two passes.
    fn naive(values: &[f64]) -> (f64, f64, f64, f64, f64) {
        let count = f64::from(u32::try_from(values.len()).expect("a short window"));
        let sum: f64 = values.iter().sum();
        let mean = sum / count;
        let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / count;
        let minimum = values.iter().copied().fold(f64::INFINITY, f64::min);
        let maximum = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        (minimum, maximum, mean, sum, variance.sqrt())
    }

    /// Whether a window of `values` passes with these limits.
    fn passes(settings: &NumericStatisticsSettings, values: &[f64]) -> bool {
        let mut check = NumericStatistics::new(settings).expect("valid settings");
        let numbers: Vec<_> = values.iter().map(|v| Value::Number(*v)).collect();
        window(&mut check, &numbers).status == Status::Passed
    }

    #[test]
    fn numeric_statistics_starts_from_the_first_value_not_from_zero() {
        let mut settings = no_limits();
        settings.minimum_lower = Some(5.0);
        settings.maximum_upper = Some(6.0);
        assert!(passes(&settings, &[5.0, 6.0]));
        // Only negative values, which a start from zero would hide.
        settings.minimum_lower = Some(-9.0);
        settings.maximum_upper = Some(-5.0);
        assert!(passes(&settings, &[-9.0, -7.0, -5.0]));
        assert!(!passes(&settings, &[-9.0, -7.0, -4.0]));
    }

    #[test]
    fn numeric_statistics_gets_the_mean_and_deviation_of_many_values() {
        // Mean 5 and population standard deviation 2.
        let values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];
        let mut settings = no_limits();
        settings.mean_lower = Some(5.0);
        settings.mean_upper = Some(5.0);
        settings.standard_deviation_lower = Some(2.0);
        settings.standard_deviation_upper = Some(2.0);
        settings.sum_lower = Some(40.0);
        settings.sum_upper = Some(40.0);
        assert!(passes(&settings, &values));
        settings.standard_deviation_upper = Some(1.99);
        settings.standard_deviation_lower = Some(1.0);
        assert!(!passes(&settings, &values));
    }

    #[test]
    fn numeric_statistics_is_clean_again_after_a_window_it_could_not_judge() {
        let mut settings = no_limits();
        settings.maximum_upper = Some(10.0);
        let mut check = NumericStatistics::new(&settings).expect("valid settings");

        let infinite = window(&mut check, &[Value::Number(f64::INFINITY)]);
        assert_eq!(infinite.status, Status::Error);
        // Two values whose squared deviation does not fit in a number.
        let overflow = window(&mut check, &[Value::Number(1e200), Value::Number(-1e200)]);
        assert_eq!(overflow.status, Status::Error);
        let next = window(&mut check, &[Value::Number(1.0), Value::Number(2.0)]);
        assert_eq!(next.status, Status::Passed);
    }

    #[test]
    fn numeric_statistics_agrees_with_a_two_pass_computation() {
        // A fixed pseudo-random sequence around a large offset, where a naive running sum of
        // squares would lose precision.
        let mut state = 12_345_u64;
        let values: Vec<f64> = (0..1000)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                1.0e6 + f64::from(u32::try_from(state >> 40).expect("24 bits")) / 1000.0
            })
            .collect();
        let (minimum, maximum, mean, sum, deviation) = naive(&values);
        let around = |value: f64| (Some(value - 1.0e-6), Some(value + 1.0e-6));
        let mut settings = no_limits();
        (settings.minimum_lower, settings.minimum_upper) = around(minimum);
        (settings.maximum_lower, settings.maximum_upper) = around(maximum);
        (settings.mean_lower, settings.mean_upper) = around(mean);
        (settings.sum_lower, settings.sum_upper) = around(sum);
        (
            settings.standard_deviation_lower,
            settings.standard_deviation_upper,
        ) = around(deviation);
        let mut check = NumericStatistics::new(&settings).expect("valid settings");
        let numbers: Vec<_> = values.iter().map(|v| Value::Number(*v)).collect();

        let outcome = window(&mut check, &numbers);

        assert_eq!(outcome.status, Status::Passed, "{:?}", outcome.details);
    }

    #[test]
    fn numeric_statistics_checks_all_window_statistics_at_inclusive_limits() {
        let settings = NumericStatisticsSettings {
            minimum_lower: Some(0.0),
            minimum_upper: Some(0.0),
            maximum_lower: Some(2.0),
            maximum_upper: Some(2.0),
            mean_lower: Some(1.0),
            mean_upper: Some(1.0),
            sum_lower: Some(2.0),
            sum_upper: Some(2.0),
            standard_deviation_lower: Some(1.0),
            standard_deviation_upper: Some(1.0),
        };
        let mut check = NumericStatistics::new(&settings).expect("valid limits");
        let outcome = window(&mut check, &[Value::Number(0.0), Value::Number(2.0)]);

        assert_eq!(outcome.status, Status::Passed);
        assert_eq!(outcome.observed, None);
        assert_eq!(outcome.threshold, None);
        assert_eq!(outcome.details["count"], 2);
        assert_eq!(outcome.details["outside_limits"], serde_json::json!([]));
    }

    #[test]
    fn numeric_statistics_fails_when_any_lower_or_upper_limit_is_crossed() {
        let cases = [
            (
                NumericStatisticsSettings {
                    minimum_lower: Some(1.0),
                    ..no_limits()
                },
                "minimum",
            ),
            (
                NumericStatisticsSettings {
                    maximum_lower: Some(3.0),
                    ..no_limits()
                },
                "maximum",
            ),
            (
                NumericStatisticsSettings {
                    mean_lower: Some(2.0),
                    ..no_limits()
                },
                "mean",
            ),
            (
                NumericStatisticsSettings {
                    sum_lower: Some(3.0),
                    ..no_limits()
                },
                "sum",
            ),
            (
                NumericStatisticsSettings {
                    standard_deviation_lower: Some(2.0),
                    ..no_limits()
                },
                "standard_deviation",
            ),
            (
                NumericStatisticsSettings {
                    minimum_upper: Some(-1.0),
                    ..no_limits()
                },
                "minimum",
            ),
            (
                NumericStatisticsSettings {
                    maximum_upper: Some(1.0),
                    ..no_limits()
                },
                "maximum",
            ),
            (
                NumericStatisticsSettings {
                    mean_upper: Some(0.0),
                    ..no_limits()
                },
                "mean",
            ),
            (
                NumericStatisticsSettings {
                    sum_upper: Some(1.0),
                    ..no_limits()
                },
                "sum",
            ),
            (
                NumericStatisticsSettings {
                    standard_deviation_upper: Some(0.0),
                    ..no_limits()
                },
                "standard_deviation",
            ),
        ];
        for (settings, statistic) in cases {
            let mut check = NumericStatistics::new(&settings).expect("valid limits");
            let outcome = window(&mut check, &[Value::Number(0.0), Value::Number(2.0)]);
            assert_eq!(outcome.status, Status::Failed, "{settings:?}");
            assert_eq!(
                outcome.details["outside_limits"],
                serde_json::json!([statistic])
            );
        }
    }

    #[test]
    fn numeric_statistics_ignores_non_numeric_values_and_resets_each_window() {
        let mut settings = no_limits();
        settings.minimum_lower = Some(0.0);
        let mut check = NumericStatistics::new(&settings).expect("valid limits");
        let values = [
            Value::Missing,
            Value::Null,
            Value::Bool(false),
            Value::Text("2"),
            Value::Composite,
            Value::Number(2.0),
        ];
        for (position, value) in (0..).zip(&values) {
            assert_eq!(
                check.observe(Observation::new(position, *value)),
                RecordVerdict::Pass
            );
        }
        let first = check.finish();
        assert_eq!(first.status, Status::Passed);
        assert_eq!(first.details["count"], 1);
        assert_eq!(first.details["outside_limits"], serde_json::json!([]));

        let second = window(&mut check, &[Value::Number(4.0)]);
        assert_eq!(second.status, Status::Passed);
        assert_eq!(second.details["count"], 1);
        assert_eq!(second.details["outside_limits"], serde_json::json!([]));
    }

    #[test]
    fn numeric_statistics_errors_without_numeric_values_or_finite_aggregates() {
        let mut settings = no_limits();
        settings.sum_upper = Some(10.0);
        let mut check = NumericStatistics::new(&settings).expect("valid limits");
        let empty = window(&mut check, &[Value::Missing, Value::Null, Value::Text("1")]);
        assert_eq!(empty.status, Status::Error);
        assert_eq!(empty.observed, None);
        assert_eq!(empty.message, "the window had no numeric value");

        let overflow = window(
            &mut check,
            &[Value::Number(f64::MAX), Value::Number(f64::MAX)],
        );
        assert_eq!(overflow.status, Status::Error);
        assert_eq!(
            overflow.message,
            "numeric statistics could not be represented as finite numbers"
        );
    }

    #[test]
    fn numeric_statistics_rejects_missing_or_inconsistent_limits() {
        let mut reversed = no_limits();
        reversed.mean_lower = Some(2.0);
        reversed.mean_upper = Some(1.0);
        let mut non_finite = no_limits();
        non_finite.sum_lower = Some(f64::INFINITY);
        let mut negative_deviation = no_limits();
        negative_deviation.standard_deviation_upper = Some(-1.0);

        for settings in [no_limits(), reversed, non_finite, negative_deviation] {
            assert!(matches!(
                NumericStatistics::new(&settings),
                Err(Error::Config(_))
            ));
        }
    }
}
