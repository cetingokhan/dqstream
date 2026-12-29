// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The share of records whose fields are not the listed ones: a required field is absent, or
//! there is a field that nobody listed.
//!
//! The engine compares the keys while it parses the record, see `docs/design/schema-checks.md`.
//! This check counts what it is told, and keeps the names of a limited number of unexpected
//! fields if the user asks for them.

use dqstream_sdk::{
    Error, MAX_OBJECT_NAMES, ObjectRequest, Outcome, RecordCheck, RecordObservation, RecordVerdict,
    Severity, Status,
};
use serde::Deserialize;

/// The most unexpected names of a window that can be asked for.
const MOST_NAMES: usize = 100;

/// The longest unexpected name that is kept, in bytes.
const MOST_NAME_BYTES: usize = 100;

/// Settings of a `kind: schema_drift` check.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaDriftSettings {
    /// The object whose fields are compared: `$` for the record itself, or a path such as
    /// `$.payload`.
    pub object: String,
    /// The fields that every record has to have.
    pub required: Vec<String>,
    /// The fields that a record may have.
    #[serde(default)]
    pub optional: Vec<String>,
    /// The largest share of records with other fields that still passes, from 0 to 1.
    pub max_violation_ratio: f64,
    /// How many different unexpected fields of a window are named in the result; none if not set,
    /// since a name can be personal data.
    #[serde(default)]
    pub max_names: usize,
}

/// Compares the fields of an object with a list.
#[derive(Debug)]
pub struct SchemaDrift {
    /// Where the object is.
    object: String,
    /// The listed names, the required ones first.
    listed: Vec<String>,
    /// The required ones, one bit for each.
    required: Vec<u64>,
    /// Largest share of records with other fields that passes.
    max: f64,
    /// Records of the current window without each required field.
    missing: Vec<u64>,
    /// What else was counted in the current window.
    counts: Counts,
    /// Unexpected fields of the current window.
    names: Names,
}

/// What a [`SchemaDrift`] counts in a window. All of them are records.
#[derive(Debug, Default)]
struct Counts {
    /// Those that were read.
    seen: u64,
    /// Those that broke the rule.
    broken: u64,
    /// Those without the object.
    absent: u64,
    /// Those with an unexpected field.
    unexpected: u64,
    /// Of those, the ones with an unexpected field that is not in [`Names`].
    not_named: u64,
}

/// The unexpected fields of a window, up to a limit. It allocates only when it is made.
#[derive(Debug)]
struct Names {
    /// The most fields that are kept.
    most: usize,
    /// The [`tag`] of each, which is compared before the name.
    tags: Vec<u64>,
    /// The fields.
    fields: Vec<Named>,
}

/// An unexpected field.
#[derive(Debug)]
struct Named {
    /// Its name, followed by zeros.
    bytes: [u8; MOST_NAME_BYTES],
    /// How long the name is.
    len: usize,
    /// Records that have it.
    records: u64,
    /// The last of those, as a value of [`Counts::seen`], since a record can have it twice.
    last: u64,
}

impl Named {
    /// The bytes of the name.
    fn name(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// Tells most names apart at the cost of comparing a number.
///
/// # Arguments
///
/// * `name` - the bytes of a name.
#[inline]
fn tag(name: &[u8]) -> u64 {
    let (first, last) = match (name.first_chunk(), name.last_chunk()) {
        (Some(first), Some(last)) => (u64::from_le_bytes(*first), u64::from_le_bytes(*last)),
        _ => (
            name.iter()
                .fold(0, |word, &byte| word << 8 | u64::from(byte)),
            0,
        ),
    };
    (first ^ last.rotate_left(29)).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ name.len() as u64
}

impl Names {
    /// Counts a record for a field. Returns whether the field is kept.
    ///
    /// # Arguments
    ///
    /// * `name` - the name of the field.
    /// * `record` - number of the record in its window.
    fn note(&mut self, name: &str, record: u64) -> bool {
        let name = name.as_bytes();
        let tag = tag(name);
        let known =
            (0..self.tags.len()).find(|&at| self.tags[at] == tag && self.fields[at].name() == name);
        if let Some(at) = known {
            let field = &mut self.fields[at];
            field.records += u64::from(field.last != record);
            field.last = record;
            return true;
        }
        if self.fields.len() == self.most || name.len() > MOST_NAME_BYTES {
            return false;
        }
        let mut bytes = [0; MOST_NAME_BYTES];
        bytes[..name.len()].copy_from_slice(name);
        self.tags.push(tag);
        self.fields.push(Named {
            bytes,
            len: name.len(),
            records: 1,
            last: record,
        });
        true
    }
}

impl SchemaDrift {
    /// Takes the fields and the threshold from the settings.
    ///
    /// # Arguments
    ///
    /// * `settings` - the object, its fields, the largest ratio that passes and how many
    ///   unexpected fields are named.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if there are too many fields or one is listed twice, if
    /// `max_violation_ratio` is not between 0 and 1, or if `max_names` is above its limit.
    pub fn new(settings: &SchemaDriftSettings) -> Result<Self, Error> {
        let (max, most) = (settings.max_violation_ratio, settings.max_names);
        if !(0.0..=1.0).contains(&max) {
            return Err(Error::Config(format!(
                "max_violation_ratio must be between 0 and 1, not {max}"
            )));
        }
        if most > MOST_NAMES {
            return Err(Error::Config(format!(
                "max_names must be at most {MOST_NAMES}, not {most}"
            )));
        }
        let mut listed = settings.required.clone();
        listed.extend_from_slice(&settings.optional);
        if listed.len() > MAX_OBJECT_NAMES {
            return Err(Error::Config(format!(
                "required and optional can list at most {MAX_OBJECT_NAMES} fields together, not {}",
                listed.len()
            )));
        }
        let mut names = std::collections::HashSet::new();
        if let Some(name) = listed.iter().find(|name| !names.insert(name.as_str())) {
            return Err(Error::Config(format!(
                "'{name}' is listed twice in required and optional"
            )));
        }
        let mut required = vec![0; listed.len().div_ceil(64)];
        for bit in 0..settings.required.len() {
            required[bit / 64] |= 1 << (bit % 64);
        }
        Ok(Self {
            object: settings.object.clone(),
            listed,
            required,
            max,
            missing: vec![0; settings.required.len()],
            counts: Counts::default(),
            names: Names {
                most,
                tags: Vec::with_capacity(most),
                fields: Vec::with_capacity(most),
            },
        })
    }
}

impl RecordCheck for SchemaDrift {
    fn object(&self) -> Option<ObjectRequest<'_>> {
        Some(ObjectRequest::new(
            &self.object,
            &self.listed,
            self.names.most > 0,
        ))
    }

    fn observe(&mut self, observation: RecordObservation<'_>) -> RecordVerdict {
        let counts = &mut self.counts;
        counts.seen += 1;
        let broken = if let Some(object) = observation.object.filter(|object| object.present) {
            let mut lacks = false;
            for (word, (required, seen)) in self.required.iter().zip(object.seen).enumerate() {
                let mut missing = required & !seen;
                lacks |= missing != 0;
                while missing != 0 {
                    self.missing[word * 64 + missing.trailing_zeros() as usize] += 1;
                    missing &= missing - 1;
                }
            }
            if object.unexpected > 0 {
                counts.unexpected += 1;
                // The engine names only the first unexpected fields of a record.
                let mut all_named = object.unexpected as usize == object.names.len();
                for name in object.names {
                    all_named &= self.names.note(name, counts.seen);
                }
                counts.not_named += u64::from(!all_named);
            }
            lacks || object.unexpected > 0
        } else {
            counts.absent += 1;
            !self.missing.is_empty()
        };
        if broken {
            counts.broken += 1;
            RecordVerdict::Violation
        } else {
            RecordVerdict::Pass
        }
    }

    fn memory_bound(&self, _records: u64) -> Option<usize> {
        let listed: usize = self
            .listed
            .iter()
            .map(|name| size_of::<String>() + name.capacity())
            .sum();
        Some(
            size_of::<Self>()
                + self.object.capacity()
                + listed
                + size_of::<u64>() * (self.required.len() + self.missing.len())
                + self.names.most * (size_of::<u64>() + size_of::<Named>()),
        )
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "window sizes are far below 2^52"
    )]
    fn finish(&mut self) -> Outcome {
        let counts = std::mem::take(&mut self.counts);
        let max = self.max;
        let observed = (counts.seen > 0).then(|| counts.broken as f64 / counts.seen as f64);
        let (status, severity, message) = match observed {
            None => (
                Status::Error,
                Severity::Critical,
                "no record in the window could be read".to_string(),
            ),
            Some(ratio) if ratio <= max => (
                Status::Passed,
                Severity::Info,
                format!("share of records with other fields {ratio:.4} is within {max}"),
            ),
            Some(ratio) => (
                Status::Failed,
                Severity::Warning,
                format!("share of records with other fields {ratio:.4} is above {max}"),
            ),
        };
        let missing: serde_json::Map<_, _> = self
            .listed
            .iter()
            .zip(&mut self.missing)
            .map(|(name, records)| (name, std::mem::take(records)))
            .filter(|(_, records)| *records > 0)
            .map(|(name, records)| (name.clone(), records.into()))
            .collect();
        self.names.tags.clear();
        let unexpected: serde_json::Map<_, _> = self
            .names
            .fields
            .drain(..)
            .map(|field| {
                let name = String::from_utf8_lossy(field.name()).into_owned();
                (name, field.records.into())
            })
            .collect();
        let mut details = serde_json::Map::new();
        details.insert("object_absent".into(), counts.absent.into());
        details.insert("missing".into(), missing.into());
        details.insert("with_unexpected".into(), counts.unexpected.into());
        details.insert("unexpected".into(), unexpected.into());
        details.insert("unexpected_not_named".into(), counts.not_named.into());
        Outcome {
            status,
            severity,
            observed,
            threshold: Some(max),
            message,
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{
        Error, ObjectKeys, Outcome, RecordCheck, RecordObservation, RecordVerdict, Status,
    };
    use serde_json::{Value, json};

    use super::{MOST_NAME_BYTES, MOST_NAMES, SchemaDrift, SchemaDriftSettings};

    /// `id` and `amount` are required, `note` is optional.
    fn settings(max_violation_ratio: f64, max_names: usize) -> SchemaDriftSettings {
        SchemaDriftSettings {
            object: "$.payload".into(),
            required: vec!["id".into(), "amount".into()],
            optional: vec!["note".into()],
            max_violation_ratio,
            max_names,
        }
    }

    fn check(max_violation_ratio: f64, max_names: usize) -> SchemaDrift {
        SchemaDrift::new(&settings(max_violation_ratio, max_names)).expect("valid settings")
    }

    /// Gives the check a record: the listed fields it has as bits, and its unexpected ones.
    fn record(check: &mut SchemaDrift, seen: u64, unexpected: &[&str]) -> RecordVerdict {
        let mut observation = RecordObservation::new(0, &[]);
        let count = u32::try_from(unexpected.len()).expect("few");
        let asked = check.object().expect("an object").keep_names;
        let names = if asked { unexpected } else { &[] };
        let seen = [seen];
        observation.object = Some(ObjectKeys::new(true, &seen, count, names));
        check.observe(observation)
    }

    fn details(outcome: Outcome) -> Value {
        Value::Object(outcome.details)
    }

    #[test]
    fn a_missing_and_an_unexpected_field_break_the_rule_and_an_optional_one_does_not() {
        let mut check = check(0.5, 10);
        assert_eq!(record(&mut check, 0b011, &[]), RecordVerdict::Pass);
        assert_eq!(record(&mut check, 0b111, &[]), RecordVerdict::Pass);
        assert_eq!(record(&mut check, 0b101, &[]), RecordVerdict::Violation);
        assert_eq!(
            record(&mut check, 0b011, &["new"]),
            RecordVerdict::Violation
        );
        let outcome = check.finish();
        assert_eq!(
            (outcome.status, outcome.observed),
            (Status::Passed, Some(0.5))
        );
        assert_eq!(
            details(outcome),
            json!({
                "object_absent": 0, "missing": { "amount": 1 }, "with_unexpected": 1,
                "unexpected": { "new": 1 }, "unexpected_not_named": 0
            })
        );
    }

    #[test]
    fn a_rename_shows_in_the_window_it_happens_in_and_leaves_nothing_behind() {
        let mut check = check(0.0, 10);
        for renamed in [0, 2, 3, 0] {
            for n in 0..3 {
                if n < 3 - renamed {
                    record(&mut check, 0b011, &[]);
                } else {
                    record(&mut check, 0b001, &["total_amount"]);
                }
            }
            let outcome = check.finish();
            let status = if renamed == 0 {
                Status::Passed
            } else {
                Status::Failed
            };
            assert_eq!(outcome.status, status, "{renamed}");
            let details = details(outcome);
            if renamed == 0 {
                assert_eq!(details["missing"], json!({}));
                assert_eq!(details["unexpected"], json!({}));
            } else {
                assert_eq!(details["missing"], json!({ "amount": renamed }));
                assert_eq!(details["unexpected"], json!({ "total_amount": renamed }));
            }
        }
    }

    #[test]
    fn an_absent_object_is_counted_apart_from_missing_fields() {
        let mut check = check(1.0, 0);
        let mut observation = RecordObservation::new(0, &[]);
        observation.object = Some(ObjectKeys::default());
        assert_eq!(check.observe(observation), RecordVerdict::Violation);
        let details = details(check.finish());
        assert_eq!(details["object_absent"], 1);
        assert_eq!(details["missing"], json!({}));

        // Without a required field there is nothing that the record lacks.
        let mut check = SchemaDrift::new(&SchemaDriftSettings {
            required: vec![],
            ..settings(0.0, 0)
        })
        .expect("valid settings");
        assert_eq!(check.observe(observation), RecordVerdict::Pass);
    }

    #[test]
    fn names_are_kept_only_on_request_and_up_to_a_limit() {
        let mut silent = check(1.0, 0);
        record(&mut silent, 0b011, &["new"]);
        let found = details(silent.finish());
        assert_eq!(found["unexpected"], json!({}));
        assert_eq!(found["with_unexpected"], 1);
        assert_eq!(found["unexpected_not_named"], 1);

        let mut check = check(1.0, 2);
        let before = check.memory_bound(1);
        let (fits, long) = ("x".repeat(MOST_NAME_BYTES), "x".repeat(MOST_NAME_BYTES + 1));
        // Twice in one record counts once, and a name that is too long takes no place.
        record(&mut check, 0b011, &["a", "a", &long]);
        record(&mut check, 0b011, &["a", &fits]);
        for n in 0..1_000 {
            record(&mut check, 0b011, &[&format!("field_{n}")]);
        }
        assert_eq!(check.names.fields.capacity(), 2);
        assert_eq!(check.memory_bound(1), before);
        let found = details(check.finish());
        assert_eq!(found["unexpected"], json!({ "a": 2, fits: 1 }));
        assert_eq!(found["with_unexpected"], 1_002);
        assert_eq!(found["unexpected_not_named"], 1_001);
    }

    #[test]
    fn counts_each_required_field_beyond_the_first_64() {
        let names: Vec<String> = (0..130).map(|n| format!("field_{n}")).collect();
        let mut check = SchemaDrift::new(&SchemaDriftSettings {
            required: names,
            optional: vec!["note".into()],
            ..settings(0.0, 0)
        })
        .expect("valid settings");
        let mut observation = RecordObservation::new(0, &[]);
        let seen = [!0, !1, 0b01];
        observation.object = Some(ObjectKeys::new(true, &seen, 0, &[]));
        assert_eq!(check.observe(observation), RecordVerdict::Violation);
        assert_eq!(
            details(check.finish())["missing"],
            json!({ "field_64": 1, "field_129": 1 })
        );
    }

    #[test]
    fn cannot_decide_without_records() {
        let outcome = check(1.0, 0).finish();
        assert_eq!((outcome.status, outcome.observed), (Status::Error, None));
    }

    #[test]
    fn refuses_settings_it_cannot_use_and_names_the_key() {
        let mut twice = settings(0.0, 0);
        twice.optional.push("id".into());
        let mut many = settings(0.0, 0);
        many.optional = (0..1_000).map(|n| n.to_string()).collect();
        for (settings, key) in [
            (settings(-0.1, 0), "max_violation_ratio"),
            (settings(1.1, 0), "max_violation_ratio"),
            (settings(f64::NAN, 0), "max_violation_ratio"),
            (settings(0.0, MOST_NAMES + 1), "max_names"),
            (twice, "'id' is listed twice"),
            (many, "at most 1000"),
        ] {
            let Err(Error::Config(message)) = SchemaDrift::new(&settings) else {
                panic!("accepted: {key}");
            };
            assert!(message.contains(key), "{message}");
        }
    }
}
