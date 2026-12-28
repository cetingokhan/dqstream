// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The checks a benchmark puts on each field: `null_ratio` always, and others on top of it. One of
//! them, `schema_drift`, is a check of the record.

use std::{path::PathBuf, sync::OnceLock};

use serde_json::{Value, json};

use crate::records::{field_name, holds_text};

/// Checks that can be added to `null_ratio`, by the kind they have in the pipeline file.
pub(crate) const EXTRA: [&str; 6] = [
    "duplicate_ratio",
    "text_pattern",
    "numeric_statistics",
    "psi_drift",
    "value_type",
    DRIFT,
];

/// The checks of the set called `all`: those the published figures were measured with, so that
/// later runs stay comparable with them.
const ALL_KINDS: [&str; 5] = [
    "duplicate_ratio",
    "text_pattern",
    "numeric_statistics",
    "value_type",
    DRIFT,
];

/// The checks other tools are compared on: those of `all`, with a limit on each of the five
/// statistics, so that every tool has to work all of them out.
const COMPARED_KINDS: [&str; 5] = [
    "duplicate_ratio",
    "text_pattern",
    EVERY_STATISTIC,
    "value_type",
    DRIFT,
];

/// The check of the record, which compares the names of its fields with a list.
pub(crate) const DRIFT: &str = "schema_drift";

/// The record in the pipeline file that [`DRIFT`] belongs to.
pub(crate) const RECORD: &str = "order";

/// Stands for `numeric_statistics` with a limit on each statistic.
const EVERY_STATISTIC: &str = "every_statistic";

/// Numeric fields that the baseline of `psi_drift` describes, counted from the first field.
const BASELINE_FIELDS: usize = 64;

/// The checks of every field: `null_ratio`, and the given kinds where they apply to the field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Checks(&'static [&'static str]);

impl Default for Checks {
    /// `null_ratio` alone, which is what the published figures were measured with.
    fn default() -> Self {
        Self::NULL_RATIO
    }
}

impl Checks {
    /// `null_ratio` alone.
    pub(crate) const NULL_RATIO: Self = Self(&[]);

    /// `null_ratio` and every check of [`ALL_KINDS`].
    pub(crate) const ALL: Self = Self(&ALL_KINDS);

    /// `null_ratio` and one more check.
    ///
    /// # Arguments
    ///
    /// * `kind` - one of [`EXTRA`].
    pub(crate) fn with(kind: &str) -> Option<Self> {
        let at = EXTRA.iter().position(|extra| *extra == kind)?;
        Some(Self(&EXTRA[at..=at]))
    }

    /// Reads the name given on the command line: `null_ratio`, `all`, `compared`, or one of [`EXTRA`].
    ///
    /// # Arguments
    ///
    /// * `name` - the text after `--checks`.
    pub(crate) fn parse(name: &str) -> Option<Self> {
        match name {
            "null_ratio" => Some(Self::NULL_RATIO),
            "all" => Some(Self::ALL),
            "compared" => Some(Self(&COMPARED_KINDS)),
            kind => Self::with(kind),
        }
    }

    /// What the report calls this set.
    pub(crate) fn name(self) -> String {
        match self.0 {
            [] => "null_ratio".to_string(),
            extra if extra == ALL_KINDS => "all".to_string(),
            extra if extra == COMPARED_KINDS => "compared".to_string(),
            [kind] => format!("null_ratio + {kind}"),
            kinds => format!("null_ratio + {}", kinds.join(" + ")),
        }
    }

    /// The checks of one field, as `(kind, config)`.
    ///
    /// The settings are loose enough for the generated records to pass, and the check that
    /// applies to a value is one that reads it: text is matched, numbers are summed up.
    ///
    /// # Arguments
    ///
    /// * `field` - its number, from 0.
    pub(crate) fn of(self, field: usize) -> Vec<(&'static str, Value)> {
        let mut checks = vec![("null_ratio", json!({ "max_null_ratio": 0.1 }))];
        for kind in self.0 {
            let mut name = *kind;
            let config = match *kind {
                "duplicate_ratio" => {
                    json!({ "max_duplicate_ratio": 1.0, "max_distinct_values": 1000 })
                }
                "text_pattern" if holds_text(field) => json!({
                    "pattern": "[a-z]+", "min_length": 1, "max_length": 16,
                    "max_invalid_ratio": 0.1,
                }),
                "numeric_statistics" if !holds_text(field) => {
                    json!({ "minimum_lower": 0, "maximum_upper": 1000 })
                }
                // Close to what the values are, evenly spread from 0.25 to 499.25: a tool that gets
                // a statistic wrong does not pass. The sum depends on the size of the window.
                EVERY_STATISTIC if !holds_text(field) => {
                    name = "numeric_statistics";
                    json!({
                        "minimum_lower": 0.25, "minimum_upper": 25,
                        "maximum_lower": 475, "maximum_upper": 499.25,
                        "mean_lower": 225, "mean_upper": 275,
                        "sum_lower": 1, "sum_upper": 1e12,
                        "standard_deviation_lower": 135, "standard_deviation_upper": 155,
                    })
                }
                "psi_drift" if !holds_text(field) => json!({
                    "baseline": baseline(), "baseline_field": field_name(field), "max_psi": 1.0,
                }),
                "value_type" => json!({
                    "expected": [if holds_text(field) { "text" } else { "number" }],
                    "max_violation_ratio": 0,
                }),
                _ => continue,
            };
            checks.push((name, config));
        }
        checks
    }

    /// The settings of [`DRIFT`] on the object that holds the fields, if the set has it. Every
    /// generated record has exactly the listed fields.
    ///
    /// # Arguments
    ///
    /// * `fields` - how many fields are checked.
    pub(crate) fn drift(self, fields: usize) -> Option<Value> {
        self.0.contains(&DRIFT).then(|| {
            let names: Vec<String> = std::iter::once("pad".to_string())
                .chain((0..fields).map(field_name))
                .collect();
            json!({
                "object": "$.payload", "required": names,
                "max_violation_ratio": 0, "max_names": 20,
            })
        })
    }

    /// The `checks` of a field as a flow sequence of the pipeline file.
    ///
    /// # Arguments
    ///
    /// * `field` - its number, from 0.
    pub(crate) fn yaml(self, field: usize) -> String {
        // JSON is YAML.
        let entries: Vec<Value> = self
            .of(field)
            .into_iter()
            .map(|(kind, config)| json!({ "kind": kind, "config": config }))
            .collect();
        Value::Array(entries).to_string()
    }
}

/// A baseline in which every numeric field is spread evenly from 0 to 500 in ten bins, as the
/// generated records are; written to the temporary folder the first time it is asked for.
fn baseline() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let path = std::env::temp_dir().join("dqstream-bench-baseline.json");
        let distribution = json!({
            "type": "numeric",
            "edges": [50, 100, 150, 200, 250, 300, 350, 400, 450],
            "counts": [100, 100, 100, 100, 100, 100, 100, 100, 100, 100],
        });
        let fields: serde_json::Map<String, Value> = (0..BASELINE_FIELDS)
            .filter(|field| !holds_text(*field))
            .map(|field| (field_name(field), distribution.clone()))
            .collect();
        let file = json!({ "schema_version": 1, "kind": "dqstream.baseline", "fields": fields });
        // A failure shows when the check is built, which names the file.
        let _ = std::fs::write(&path, file.to_string());
        path
    })
}

#[cfg(test)]
mod tests {
    use super::{ALL_KINDS, Checks, EXTRA};

    fn kinds(checks: Checks, field: usize) -> Vec<&'static str> {
        checks.of(field).into_iter().map(|(kind, _)| kind).collect()
    }

    #[test]
    fn leaves_null_ratio_alone_by_default() {
        assert_eq!(Checks::default(), Checks::NULL_RATIO);
        assert_eq!(kinds(Checks::NULL_RATIO, 0), ["null_ratio"]);
    }

    #[test]
    fn puts_each_check_on_the_fields_it_reads() {
        // Fields 2 and 3 of the generated records hold text, the others numbers.
        assert_eq!(
            kinds(Checks::ALL, 0),
            [
                "null_ratio",
                "duplicate_ratio",
                "numeric_statistics",
                "value_type"
            ]
        );
        assert_eq!(
            kinds(Checks::ALL, 2),
            [
                "null_ratio",
                "duplicate_ratio",
                "text_pattern",
                "value_type"
            ]
        );
    }

    #[test]
    fn lists_every_field_for_the_check_of_the_record() {
        let config = Checks::ALL.drift(2).expect("a check");
        assert_eq!(
            config["required"],
            serde_json::json!(["pad", "amount", "price"])
        );
        assert_eq!(Checks::NULL_RATIO.drift(2), None);
    }

    #[test]
    fn reads_what_the_command_line_names() {
        assert_eq!(Checks::parse("all"), Some(Checks::ALL));
        assert_eq!(Checks::parse("null_ratio"), Some(Checks::NULL_RATIO));
        for kind in EXTRA {
            assert_eq!(
                Checks::parse(kind).map(Checks::name),
                Some(format!("null_ratio + {kind}"))
            );
        }
        assert_eq!(Checks::parse("magic"), None);
    }

    #[test]
    fn keeps_the_set_of_the_published_figures_as_all() {
        assert_eq!(Checks::ALL.name(), "all");
        assert!(!ALL_KINDS.contains(&"psi_drift"));
        assert_eq!(
            kinds(Checks::with("psi_drift").expect("a check"), 2),
            ["null_ratio"]
        );
    }

    #[test]
    fn limits_every_statistic_when_tools_are_compared() {
        let checks = Checks::parse("compared").expect("a set");
        assert_eq!(checks.name(), "compared");
        assert_eq!(kinds(checks, 0), kinds(Checks::ALL, 0));
        assert_eq!(kinds(checks, 2), kinds(Checks::ALL, 2));
        let (_, limits) = &checks.of(0)[2];
        assert_eq!(limits.as_object().map(serde_json::Map::len), Some(10));
    }

    #[test]
    fn writes_a_list_the_pipeline_file_reads() {
        let text = Checks::ALL.yaml(2);
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("JSON");
        assert_eq!(parsed.as_array().map(Vec::len), Some(4));
    }
}
