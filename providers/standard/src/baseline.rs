// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Baseline files: the distribution a field is expected to have, written once and compared with
//! every window.
//!
//! The format is a [public contract](../../../docs/contracts.md#baseline-file). A file is read and
//! checked once per process, prepared for the record path, and shared by every lane of every
//! check that names it.

use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};

use dqstream_sdk::Error;
use serde::{Deserialize, Serialize};

/// What the `kind` of every baseline file says.
pub const BASELINE_KIND: &str = "dqstream.baseline";

/// The version of the format that this build reads and writes.
pub const BASELINE_VERSION: u32 = 1;

/// Most bins a numeric distribution may have, so that a window's counters stay small.
pub const MAX_BINS: usize = 1000;

/// Largest baseline file that is read, in bytes.
pub const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;

/// Share given to a bin that holds nothing, on either side, so that its logarithm is finite.
pub(crate) const EMPTY_SHARE: f64 = 1e-4;

/// A baseline file as it is written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineFile {
    /// The version of the format: [`BASELINE_VERSION`].
    pub schema_version: u32,
    /// Always [`BASELINE_KIND`], so that another JSON file is not taken for a baseline.
    pub kind: String,
    /// For people: what the baseline was made from. Not read by checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// For people: when the baseline was made, in RFC 3339. Not read by checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// The expected distribution of each field, by the name a check gives as `baseline_field`.
    pub fields: BTreeMap<String, Distribution>,
}

/// The expected distribution of one field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Distribution {
    /// Numbers, counted in fixed bins.
    Numeric(NumericDistribution),
}

/// How many values fell in each bin that the cut points make.
///
/// `edges` has `k` cut points and `counts` has `k + 1` bins: below the first edge, between two
/// edges, and from the last edge on. A value equal to an edge belongs to the bin above it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumericDistribution {
    /// Finite cut points in strictly increasing order; at least one.
    pub edges: Vec<f64>,
    /// Values counted in each bin; one more than `edges`, and not all zero.
    pub counts: Vec<u64>,
}

/// The part of a file that says which format it has; read first, so that a newer file gets a
/// plain message instead of a complaint about keys it does not know.
#[derive(Deserialize)]
struct Header {
    /// The version of the format.
    schema_version: Option<u32>,
    /// What the file is.
    kind: Option<String>,
}

/// A numeric distribution prepared for the record path: the cut points, and the expected share and
/// its logarithm of each bin.
#[derive(Debug)]
pub(crate) struct NumericBins {
    /// Cut points, strictly increasing and finite.
    edges: Box<[f64]>,
    /// Expected share of each bin, at least [`EMPTY_SHARE`].
    expected: Box<[f64]>,
    /// Natural logarithm of each `expected`.
    ln_expected: Box<[f64]>,
}

impl NumericBins {
    /// Checks a distribution and prepares it.
    ///
    /// # Arguments
    ///
    /// * `distribution` - as the file has it.
    ///
    /// # Errors
    ///
    /// Returns a reason, without the field or file, if the distribution breaks a rule of the format.
    fn new(distribution: &NumericDistribution) -> Result<Self, String> {
        let NumericDistribution { edges, counts } = distribution;
        if edges.is_empty() {
            return Err("needs at least one edge".into());
        }
        if counts.len() != edges.len() + 1 {
            return Err(format!(
                "has {} edges and so needs {} counts, not {}",
                edges.len(),
                edges.len() + 1,
                counts.len()
            ));
        }
        if counts.len() > MAX_BINS {
            return Err(format!(
                "has {} bins, more than the {MAX_BINS} allowed",
                counts.len()
            ));
        }
        if let Some(edge) = edges.iter().find(|edge| !edge.is_finite()) {
            return Err(format!("has an edge that is not a finite number: {edge}"));
        }
        if let Some((before, after)) = edges
            .iter()
            .zip(&edges[1..])
            .find(|(before, after)| before >= after)
        {
            return Err(format!(
                "edges must increase strictly, but {before} is followed by {after}"
            ));
        }
        let total = counts
            .iter()
            .try_fold(0_u64, |sum, count| sum.checked_add(*count))
            .ok_or("counts add up to more than a 64-bit number holds")?;
        if total == 0 {
            return Err("counts are all zero".into());
        }

        #[expect(
            clippy::cast_precision_loss,
            reason = "a share is a ratio; counts beyond 2^52 lose digits nobody reads"
        )]
        let expected: Box<[f64]> = counts
            .iter()
            .map(|count| (*count as f64 / total as f64).max(EMPTY_SHARE))
            .collect();
        let ln_expected = expected.iter().map(|share| share.ln()).collect();
        Ok(Self {
            edges: edges.as_slice().into(),
            expected,
            ln_expected,
        })
    }

    /// How many bins there are.
    pub(crate) fn len(&self) -> usize {
        self.expected.len()
    }

    /// The bin a finite or infinite number belongs to; the caller leaves out NaN.
    ///
    /// # Arguments
    ///
    /// * `value` - not NaN.
    #[inline]
    pub(crate) fn bin(&self, value: f64) -> usize {
        self.edges.partition_point(|edge| *edge <= value)
    }

    /// The lower and upper edge of a bin; `None` where the bin is open.
    ///
    /// # Arguments
    ///
    /// * `bin` - less than [`Self::len`].
    pub(crate) fn range(&self, bin: usize) -> (Option<f64>, Option<f64>) {
        let lower = bin
            .checked_sub(1)
            .and_then(|at| self.edges.get(at))
            .copied();
        (lower, self.edges.get(bin).copied())
    }

    /// The population stability index of the counted values against the expected shares.
    ///
    /// Each bin adds `(a - e) * (ln a - ln e)`, where `a` is its share of `total` and `e` its
    /// expected share, both at least [`EMPTY_SHARE`]. Bins are added in order, so the same counts
    /// always give the same number.
    ///
    /// # Arguments
    ///
    /// * `counts` - values counted in each bin; as many as [`Self::len`].
    /// * `total` - the sum of `counts`, more than zero.
    /// * `each` - called with every bin and what it adds.
    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    pub(crate) fn psi(&self, counts: &[u64], total: u64, mut each: impl FnMut(usize, f64)) -> f64 {
        let total = total as f64;
        let mut sum = 0.0;
        for (bin, ((count, expected), ln_expected)) in counts
            .iter()
            .zip(&self.expected)
            .zip(&self.ln_expected)
            .enumerate()
        {
            let actual = (*count as f64 / total).max(EMPTY_SHARE);
            let part = (actual - expected) * (actual.ln() - ln_expected);
            each(bin, part);
            sum += part;
        }
        sum
    }
}

/// A checked baseline file, with each distribution prepared.
#[derive(Debug)]
pub(crate) struct Baseline {
    /// The prepared distributions, by field.
    fields: BTreeMap<String, Arc<NumericBins>>,
}

impl Baseline {
    /// Checks a parsed file and prepares its distributions.
    ///
    /// # Arguments
    ///
    /// * `file` - as it was read.
    ///
    /// # Errors
    ///
    /// Returns a reason if the file is of another version or kind, or a distribution breaks a rule.
    fn new(file: &BaselineFile) -> Result<Self, String> {
        known_format(Some(file.schema_version), Some(&file.kind))?;
        let fields = file
            .fields
            .iter()
            .map(|(field, distribution)| {
                let Distribution::Numeric(numeric) = distribution;
                NumericBins::new(numeric)
                    .map(|bins| (field.clone(), Arc::new(bins)))
                    .map_err(|reason| format!("field '{field}' {reason}"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { fields })
    }

    /// Reads and checks a baseline file.
    ///
    /// # Arguments
    ///
    /// * `path` - relative to the working directory or absolute.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the file if it cannot be read, is larger than
    /// [`MAX_FILE_BYTES`], or is not a valid baseline.
    pub(crate) fn load(path: &Path) -> Result<Self, Error> {
        let fail =
            |reason: String| Error::Config(format!("baseline '{}': {reason}", path.display()));
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes))
            .map_err(|e| fail(format!("cannot be read: {e}")))?;
        if bytes.len() as u64 > MAX_FILE_BYTES {
            return Err(fail(format!("is larger than {MAX_FILE_BYTES} bytes")));
        }
        let header: Header =
            serde_json::from_slice(&bytes).map_err(|e| fail(format!("is not valid JSON: {e}")))?;
        known_format(header.schema_version, header.kind.as_deref()).map_err(fail)?;
        let file: BaselineFile = serde_json::from_slice(&bytes).map_err(|e| fail(e.to_string()))?;
        Self::new(&file).map_err(fail)
    }

    /// The prepared distribution of a field.
    ///
    /// # Arguments
    ///
    /// * `field` - the key under `fields`.
    ///
    /// # Errors
    ///
    /// Returns a reason naming the fields the baseline has, if it has no such one.
    pub(crate) fn numeric(&self, field: &str) -> Result<Arc<NumericBins>, String> {
        self.fields.get(field).map(Arc::clone).ok_or_else(|| {
            let known: Vec<&str> = self.fields.keys().map(String::as_str).collect();
            format!("has no field '{field}'. It has: [{}]", known.join(", "))
        })
    }
}

/// Refuses a file of another kind or version.
///
/// # Arguments
///
/// * `version` - its `schema_version`, if it has one.
/// * `kind` - its `kind`, if it has one.
///
/// # Errors
///
/// Returns a reason if either is missing or not what this build reads.
fn known_format(version: Option<u32>, kind: Option<&str>) -> Result<(), String> {
    if kind != Some(BASELINE_KIND) {
        return Err(format!("needs \"kind\": \"{BASELINE_KIND}\""));
    }
    match version {
        Some(BASELINE_VERSION) => Ok(()),
        Some(other) => Err(format!(
            "has schema_version {other}; this build reads version {BASELINE_VERSION}"
        )),
        None => Err("needs a schema_version".into()),
    }
}

/// The baseline files read so far, by the path the pipeline file gives; shared by every check that
/// one registry builds.
///
/// A file is read once, when the first check that names it is built, which the engine does before
/// it starts. Every later lane gets the same prepared distributions without reading anything, and
/// a file changed while running is not read again.
#[derive(Debug, Clone, Default)]
pub(crate) struct Baselines(Arc<Mutex<HashMap<PathBuf, Arc<Baseline>>>>);

impl Baselines {
    /// The baseline at `path`, read now if it was not read before.
    ///
    /// # Arguments
    ///
    /// * `path` - as the settings give it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the file is read now and cannot be used.
    pub(crate) fn get(&self, path: &Path) -> Result<Arc<Baseline>, Error> {
        // The map stays whole if a holder panicked, since entries are only inserted complete.
        let mut read = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(baseline) = read.get(path) {
            return Ok(Arc::clone(baseline));
        }
        let baseline = Arc::new(Baseline::load(path)?);
        read.insert(path.to_path_buf(), Arc::clone(&baseline));
        Ok(baseline)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dqstream_sdk::Error;
    use proptest::{collection::vec, prelude::*};
    use serde_json::json;

    use super::{Baseline, Baselines, EMPTY_SHARE, MAX_BINS, NumericBins, NumericDistribution};
    use crate::test_dir::TestDir;

    fn bins(edges: &[f64], counts: &[u64]) -> Result<NumericBins, String> {
        NumericBins::new(&NumericDistribution {
            edges: edges.to_vec(),
            counts: counts.to_vec(),
        })
    }

    fn file(fields: &serde_json::Value) -> serde_json::Value {
        json!({ "schema_version": 1, "kind": "dqstream.baseline", "fields": fields })
    }

    fn load(directory: &TestDir, content: &str) -> Result<Baseline, String> {
        let path = directory.path("baseline.json");
        std::fs::write(&path, content).expect("a file");
        Baseline::load(&path).map_err(|e| e.to_string())
    }

    #[test]
    fn puts_a_value_on_an_edge_in_the_bin_above_it() {
        let bins = bins(&[10.0, 20.0], &[1, 1, 1]).expect("valid");
        assert_eq!(bins.len(), 3);
        for (value, bin) in [
            (f64::NEG_INFINITY, 0),
            (-1e300, 0),
            (9.999, 0),
            (10.0, 1),
            (19.999, 1),
            (20.0, 2),
            (f64::INFINITY, 2),
        ] {
            assert_eq!(bins.bin(value), bin, "{value}");
        }
        assert_eq!(bins.range(0), (None, Some(10.0)));
        assert_eq!(bins.range(1), (Some(10.0), Some(20.0)));
        assert_eq!(bins.range(2), (Some(20.0), None));
    }

    #[test]
    fn refuses_distributions_that_break_a_rule() {
        let too_many = vec![1; MAX_BINS + 1];
        let edges: Vec<f64> = (0..u32::try_from(MAX_BINS).expect("small"))
            .map(f64::from)
            .collect();
        for (edges, counts, reason) in [
            (vec![], vec![1], "at least one edge"),
            (vec![1.0], vec![1], "needs 2 counts"),
            (vec![1.0, 1.0], vec![1, 1, 1], "increase strictly"),
            (vec![2.0, 1.0], vec![1, 1, 1], "increase strictly"),
            (vec![f64::NAN], vec![1, 1], "finite"),
            (vec![1.0], vec![0, 0], "all zero"),
            (vec![1.0], vec![u64::MAX, 1], "64-bit"),
            (edges, too_many, "more than the 1000"),
        ] {
            let error = bins(&edges, &counts).expect_err(reason);
            assert!(error.contains(reason), "{error}");
        }
    }

    #[test]
    fn psi_agrees_with_a_calculation_by_hand() {
        // Expected 0.25 each; actual 0.1, 0.2, 0.3, 0.4.
        let bins = bins(&[1.0, 2.0, 3.0], &[25, 25, 25, 25]).expect("valid");
        let by_hand: f64 = [0.1_f64, 0.2, 0.3, 0.4]
            .iter()
            .map(|actual| (actual - 0.25) * (actual / 0.25).ln())
            .sum();
        let mut parts = Vec::new();
        let psi = bins.psi(&[10, 20, 30, 40], 100, |bin, part| parts.push((bin, part)));

        assert!((psi - by_hand).abs() < 1e-12, "{psi} vs {by_hand}");
        assert!((by_hand - 0.228_2).abs() < 1e-4, "{by_hand}");
        assert_eq!(parts.len(), 4);
        assert!((parts.iter().map(|(_, part)| part).sum::<f64>() - psi).abs() < 1e-15);
    }

    /// The index of `actual` against a baseline counted as `expected`.
    fn psi_of(expected: &[u64], actual: &[u64]) -> f64 {
        let edges: Vec<f64> = (1..u32::try_from(expected.len()).expect("few bins"))
            .map(f64::from)
            .collect();
        let bins = bins(&edges, expected).expect("valid");
        bins.psi(actual, actual.iter().sum(), |_, _| {})
    }

    proptest! {
        #[test]
        fn psi_is_finite_not_negative_and_zero_for_the_same_shares(
            (expected, actual, scale) in (2_usize..40).prop_flat_map(|bins| (
                vec(0_u64..1_000, bins),
                vec(0_u64..1_000, bins),
                1_u64..1_000,
            )).prop_filter("both have values", |(expected, actual, _)| {
                expected.iter().sum::<u64>() > 0 && actual.iter().sum::<u64>() > 0
            }),
        ) {
            let psi = psi_of(&expected, &actual);
            prop_assert!(psi.is_finite() && psi >= 0.0, "{psi}");
            // The index compares shares, whatever the numbers that make them up.
            let scaled: Vec<u64> = actual.iter().map(|count| count * scale).collect();
            prop_assert!((psi_of(&expected, &scaled) - psi).abs() < 1e-9);
            // Each bin adds the same for either side.
            prop_assert!((psi_of(&actual, &expected) - psi).abs() < 1e-9);
            prop_assert!(psi_of(&expected, &expected).abs() < 1e-12);
        }
    }

    #[test]
    fn psi_gives_an_empty_bin_a_small_share_instead_of_infinity() {
        let bins = bins(&[1.0], &[0, 10]).expect("valid");
        let psi = bins.psi(&[5, 5], 10, |_, _| {});
        let by_hand = (0.5 - EMPTY_SHARE) * (0.5 / EMPTY_SHARE).ln() + (0.5 - 1.0) * 0.5_f64.ln();
        assert!(psi.is_finite() && (psi - by_hand).abs() < 1e-12, "{psi}");
        assert_eq!(bins.psi(&[0, 10], 10, |_, _| {}), 0.0);
    }

    #[test]
    fn the_example_of_the_contract_is_a_valid_baseline() {
        let contract = include_str!("../../../docs/contracts.md");
        let section = contract
            .split("\n## Baseline file")
            .nth(1)
            .expect("the baseline section");
        let example = section
            .split("```json\n")
            .nth(1)
            .and_then(|block| block.split("```").next())
            .expect("a JSON example");

        let file: super::BaselineFile = serde_json::from_str(example).expect("a baseline file");
        let baseline = Baseline::new(&file).expect("a valid baseline");

        assert_eq!(baseline.numeric("amount").expect("the field").len(), 5);
    }

    #[test]
    fn reads_a_file_and_finds_its_fields() {
        let directory = TestDir::new("baseline-reads");
        let content = file(&json!({
            "amount": { "type": "numeric", "edges": [10, 20], "counts": [1, 2, 3] },
        }))
        .to_string();
        let baseline = load(&directory, &content).expect("a valid file");
        assert_eq!(baseline.numeric("amount").expect("the field").len(), 3);
        let error = baseline.numeric("price").expect_err("no such field");
        assert!(
            error.contains("'price'") && error.contains("[amount]"),
            "{error}"
        );
    }

    #[test]
    fn refuses_files_that_cannot_be_baselines_and_names_them() {
        let directory = TestDir::new("baseline-refuses");
        let numeric = json!({ "type": "numeric", "edges": [1], "counts": [1, 1] });
        for (content, reason) in [
            ("not json".to_string(), "not valid JSON"),
            (json!({ "fields": {} }).to_string(), "needs \"kind\""),
            (
                json!({ "kind": "dqstream.baseline", "fields": {} }).to_string(),
                "needs a schema_version",
            ),
            (
                json!({ "schema_version": 2, "kind": "dqstream.baseline", "fields": {} })
                    .to_string(),
                "schema_version 2",
            ),
            (
                json!({ "schema_version": 1, "kind": "dqstream.baseline", "fields": {},
                        "extra": 1 })
                .to_string(),
                "unknown field `extra`",
            ),
            (
                file(&json!({ "amount": { "type": "categorical", "top": {} } })).to_string(),
                "unknown variant `categorical`",
            ),
            (
                file(
                    &json!({ "amount": { "type": "numeric", "edges": [1], "counts": [1, 1],
                                          "bins": 2 } }),
                )
                .to_string(),
                "unknown field `bins`",
            ),
            (
                file(
                    &json!({ "amount": numeric, "price": { "type": "numeric", "edges": [1],
                                                            "counts": [0, 0] } }),
                )
                .to_string(),
                "field 'price' counts are all zero",
            ),
        ] {
            let error = load(&directory, &content).expect_err(reason);
            assert!(
                error.contains("baseline '") && error.contains(reason),
                "{reason}: {error}"
            );
        }

        let missing = Baseline::load(&directory.path("missing.json")).map_err(|e| e.to_string());
        assert!(missing.expect_err("no file").contains("cannot be read"));
    }

    #[test]
    fn refuses_a_file_larger_than_the_limit() {
        let directory = TestDir::new("baseline-large");
        let path = directory.path("baseline.json");
        let file = std::fs::File::create(&path).expect("a file");
        file.set_len(super::MAX_FILE_BYTES + 1).expect("a size");
        let error = Baseline::load(&path).map_err(|e| e.to_string());
        assert!(error.expect_err("too large").contains("larger than"));
    }

    #[test]
    fn reads_a_file_once_and_shares_what_it_read() {
        let directory = TestDir::new("baseline-shared");
        let path = directory.path("baseline.json");
        let content = file(&json!({ "amount": { "type": "numeric", "edges": [1],
                                                "counts": [1, 1] } }));
        std::fs::write(&path, content.to_string()).expect("a file");
        let baselines = Baselines::default();

        let first = baselines.get(&path).expect("a valid file");
        std::fs::remove_file(&path).expect("removed");
        let second = baselines.get(&path).expect("read before");

        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(
            &first.numeric("amount").expect("the field"),
            &second.numeric("amount").expect("the field")
        ));
        assert!(matches!(
            Baselines::default().get(&path),
            Err(Error::Config(_))
        ));
    }
}
