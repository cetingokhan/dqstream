// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The standard provider: the built-in checks, a file source and output that need no external
//! system, and an HTTP output and notifier for any program that answers HTTP.

pub mod baseline;
#[cfg(test)]
mod conformance;
mod duplicate_ratio;
mod expression;
mod file_output;
mod file_source;
mod http;
#[cfg(test)]
mod http_server;
mod null_ratio;
mod numeric_statistics;
mod psi_drift;
mod rule;
mod schema_drift;
#[cfg(test)]
mod test_dir;
mod text_pattern;
mod unreadable_ratio;
mod value_type;

use dqstream_sdk::{Error, Provider, Registry};

use crate::baseline::Baselines;
pub use duplicate_ratio::{DuplicateRatio, DuplicateRatioSettings};
pub use file_output::{FileOutput, FileOutputConfig};
pub use file_source::{FileSource, FileSourceConfig};
pub use http::{Hidden, HttpConfig, HttpNotifier, HttpOutput};
pub use null_ratio::{NullRatio, NullRatioSettings};
pub use numeric_statistics::{NumericStatistics, NumericStatisticsSettings};
pub use psi_drift::{PsiDrift, PsiDriftSettings};
pub use rule::{Rule, RuleSettings};
pub use schema_drift::{SchemaDrift, SchemaDriftSettings};
pub use text_pattern::{TextPattern, TextPatternSettings};
pub use unreadable_ratio::{UnreadableRatio, UnreadableRatioSettings};
pub use value_type::{ValueKind, ValueType, ValueTypeSettings};

/// Offers the built-in checks, the `file` source and output, and the `http` output and notifier.
///
/// Baseline files are read once per registry, so every lane of a `psi_drift` check shares one copy.
#[derive(Debug, Clone, Copy)]
pub struct StandardProvider;

impl Provider for StandardProvider {
    fn name(&self) -> &'static str {
        "standard"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_source("file", |settings| {
            Ok(Box::new(FileSource::new(settings.parse()?)?))
        })?;
        registry.add_output("file", |settings| {
            Ok(Box::new(FileOutput::new(settings.parse()?)?))
        })?;
        registry.add_output("http", |settings| {
            Ok(Box::new(HttpOutput::new(&settings.parse()?)?))
        })?;
        registry.add_notifier("http", |settings| {
            Ok(Box::new(HttpNotifier::new(&settings.parse()?)?))
        })?;
        registry.add_check("null_ratio", |settings| {
            Ok(Box::new(NullRatio::new(&settings.parse()?)?))
        })?;
        registry.add_check("duplicate_ratio", |settings| {
            Ok(Box::new(DuplicateRatio::new(&settings.parse()?)?))
        })?;
        registry.add_check("text_pattern", |settings| {
            Ok(Box::new(TextPattern::new(&settings.parse()?)?))
        })?;
        registry.add_check("numeric_statistics", |settings| {
            Ok(Box::new(NumericStatistics::new(&settings.parse()?)?))
        })?;
        registry.add_check("value_type", |settings| {
            Ok(Box::new(ValueType::new(&settings.parse()?)?))
        })?;
        let baselines = Baselines::default();
        registry.add_check("psi_drift", move |settings| {
            Ok(Box::new(PsiDrift::new(&settings.parse()?, &baselines)?))
        })?;
        registry.add_record_check("rule", |settings, fields| {
            Ok(Box::new(Rule::new(&settings.parse()?, fields)?))
        })?;
        registry.add_record_check("schema_drift", |settings, _| {
            Ok(Box::new(SchemaDrift::new(&settings.parse()?)?))
        })?;
        registry.add_record_check("unreadable_ratio", |settings, _| {
            Ok(Box::new(UnreadableRatio::new(&settings.parse()?)?))
        })
    }
}
