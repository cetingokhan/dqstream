// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The standard provider: the built-in checks, and a file source and output that need no
//! external system.

#[cfg(test)]
mod conformance;
mod duplicate_ratio;
mod file_output;
mod file_source;
mod null_ratio;
#[cfg(test)]
mod test_dir;

use dqstream_sdk::{Error, Provider, Registry};

pub use duplicate_ratio::{DuplicateRatio, DuplicateRatioSettings};
pub use file_output::{FileOutput, FileOutputConfig};
pub use file_source::{FileSource, FileSourceConfig};
pub use null_ratio::{NullRatio, NullRatioSettings};

/// Offers the built-in checks and the `file` source and output.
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
        registry.add_check("null_ratio", |settings| {
            Ok(Box::new(NullRatio::new(&settings.parse()?)?))
        })?;
        registry.add_check("duplicate_ratio", |settings| {
            Ok(Box::new(DuplicateRatio::new(&settings.parse()?)?))
        })
    }
}
