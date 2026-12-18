// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The checks a benchmark puts on each field: `null_ratio` always, and others on top of it.

use serde_json::{Value, json};

use crate::records::holds_text;

/// Checks that can be added to `null_ratio`, by the kind they have in the pipeline file.
pub(crate) const EXTRA: [&str; 3] = ["duplicate_ratio", "text_pattern", "numeric_statistics"];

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

    /// `null_ratio` and every check of [`EXTRA`].
    pub(crate) const ALL: Self = Self(&EXTRA);

    /// `null_ratio` and one more check.
    ///
    /// # Arguments
    ///
    /// * `kind` - one of [`EXTRA`].
    pub(crate) fn with(kind: &str) -> Option<Self> {
        let at = EXTRA.iter().position(|extra| *extra == kind)?;
        Some(Self(&EXTRA[at..=at]))
    }

    /// Reads the name given on the command line: `null_ratio`, `all`, or one of [`EXTRA`].
    ///
    /// # Arguments
    ///
    /// * `name` - the text after `--checks`.
    pub(crate) fn parse(name: &str) -> Option<Self> {
        match name {
            "null_ratio" => Some(Self::NULL_RATIO),
            "all" => Some(Self::ALL),
            kind => Self::with(kind),
        }
    }

    /// What the report calls this set.
    pub(crate) fn name(self) -> String {
        match self.0 {
            [] => "null_ratio".to_string(),
            extra if extra == EXTRA => "all".to_string(),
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
                _ => continue,
            };
            checks.push((kind, config));
        }
        checks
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

#[cfg(test)]
mod tests {
    use super::{Checks, EXTRA};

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
            ["null_ratio", "duplicate_ratio", "numeric_statistics"]
        );
        assert_eq!(
            kinds(Checks::ALL, 2),
            ["null_ratio", "duplicate_ratio", "text_pattern"]
        );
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
    fn writes_a_list_the_pipeline_file_reads() {
        let text = Checks::ALL.yaml(2);
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("JSON");
        assert_eq!(parsed.as_array().map(Vec::len), Some(3));
    }
}
