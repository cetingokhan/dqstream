// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The standard provider: the built-in checks.

mod null_ratio;

use dqstream_sdk::{Error, Provider, Registry};

pub use null_ratio::{NullRatio, NullRatioSettings};

/// Offers the built-in checks.
#[derive(Debug, Clone, Copy)]
pub struct StandardProvider;

impl Provider for StandardProvider {
    fn name(&self) -> &'static str {
        "standard"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_check("null_ratio", |settings| {
            Ok(Box::new(NullRatio::new(&settings.parse()?)?))
        })
    }
}
