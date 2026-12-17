// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The statistics of a run.

use serde::Serialize;

/// A count as a number to calculate with.
///
/// # Arguments
///
/// * `count` - far below 2^52 in every run.
#[expect(clippy::cast_precision_loss, reason = "counts are far below 2^52")]
pub(crate) fn float(count: u64) -> f64 {
    count as f64
}

/// Latencies in milliseconds, with the statistics Karimov et al. report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub(crate) struct Latency {
    /// Windows that were measured.
    pub samples: usize,
    /// Mean.
    pub avg: f64,
    /// Smallest.
    pub min: f64,
    /// Largest.
    pub max: f64,
    /// Median.
    pub p50: f64,
    /// 90th percentile; `None` with fewer than 10 samples.
    pub p90: Option<f64>,
    /// 95th percentile; `None` with fewer than 20 samples.
    pub p95: Option<f64>,
    /// 99th percentile; `None` with fewer than 100 samples.
    pub p99: Option<f64>,
}

impl Latency {
    /// Summarizes `values`; all zeros if there are none.
    ///
    /// # Arguments
    ///
    /// * `values` - latencies in milliseconds, in any order.
    pub(crate) fn of(mut values: Vec<f64>) -> Self {
        values.sort_by(f64::total_cmp);
        let samples = values.len();
        let (Some(&min), Some(&max)) = (values.first(), values.last()) else {
            return Self::default();
        };
        // Nearest rank: the smallest value with at least this share of values at or below it.
        let rank = |percent: usize| values[(samples * percent).div_ceil(100).max(1) - 1];
        let enough = |needed: usize, percent| (samples >= needed).then(|| rank(percent));
        Self {
            samples,
            avg: values.iter().sum::<f64>() / float(samples as u64),
            min,
            max,
            p50: rank(50),
            p90: enough(10, 90),
            p95: enough(20, 95),
            p99: enough(100, 99),
        }
    }
}

/// How fast `y` grows with `x`: the slope of the fitted line, 0 with fewer than two points.
///
/// # Arguments
///
/// * `points` - pairs of x and y.
pub(crate) fn slope(points: &[(f64, f64)]) -> f64 {
    let n = float(points.len() as u64);
    let mean_x = points.iter().map(|p| p.0).sum::<f64>() / n;
    let mean_y = points.iter().map(|p| p.1).sum::<f64>() / n;
    let spread: f64 = points.iter().map(|p| (p.0 - mean_x).powi(2)).sum();
    if points.len() < 2 || spread == 0.0 {
        return 0.0;
    }
    points
        .iter()
        .map(|p| (p.0 - mean_x) * (p.1 - mean_y))
        .sum::<f64>()
        / spread
}

/// The median, lowest and highest of several runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub(crate) struct Spread {
    /// The middle run, or the mean of the two middle ones.
    pub median: f64,
    /// The lowest run.
    pub low: f64,
    /// The highest run.
    pub high: f64,
}

impl Spread {
    /// Summarizes the values of several runs; all zeros if there are none.
    ///
    /// # Arguments
    ///
    /// * `values` - one per run, in any order.
    pub(crate) fn of(values: impl IntoIterator<Item = f64>) -> Self {
        let mut values: Vec<f64> = values.into_iter().collect();
        values.sort_by(f64::total_cmp);
        let (Some(&low), Some(&high)) = (values.first(), values.last()) else {
            return Self::default();
        };
        let middle = values.len() / 2;
        let median = if values.len() % 2 == 1 {
            values[middle]
        } else {
            f64::midpoint(values[middle - 1], values[middle])
        };
        Self { median, low, high }
    }
}

#[cfg(test)]
mod tests {
    use super::{Latency, Spread, slope};

    #[test]
    fn leaves_out_percentiles_without_enough_samples() {
        let few = Latency::of((1..=9).map(f64::from).collect());
        assert_eq!((few.p50, few.p90, few.p99), (5.0, None, None));
        let many = Latency::of((1..=200).rev().map(f64::from).collect());
        assert_eq!((many.p90, many.p99), (Some(180.0), Some(198.0)));
        assert_eq!((many.min, many.max, many.avg), (1.0, 200.0, 100.5));
    }

    #[test]
    fn fits_a_line() {
        let points: Vec<_> = (0..10)
            .map(|x| (f64::from(x), f64::from(3 * x + 1)))
            .collect();
        assert!((slope(&points) - 3.0).abs() < 1e-9);
        assert!(slope(&points[..1]).abs() < 1e-9);
    }

    #[test]
    fn takes_the_median_of_runs() {
        let spread = Spread::of([4.0, 1.0, 9.0, 2.0]);
        assert_eq!((spread.median, spread.low, spread.high), (3.0, 1.0, 9.0));
    }
}
