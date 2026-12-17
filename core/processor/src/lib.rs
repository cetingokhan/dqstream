// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The broker independent core: reads the configured fields of each record, counts records into
//! a window per lane and feeds the checks. Records are never kept.

mod extract;
mod window;

pub use extract::Extractor;
pub use window::{
    CheckBuilder, CheckSpec, ClosedWindow, Processor, TargetSpec, WindowLimits, parse_duration,
    result_id,
};
