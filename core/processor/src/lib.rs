// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The broker independent core: reads the configured fields of each record, counts records into
//! a window per lane and feeds the checks. Records are not kept, except that the positions, and
//! if asked for the values, of those that break a rule are held for the result, up to the
//! configured limit. For the checks that ask for it, failing windows in a row are counted.

mod alerts;
mod extract;
mod footprint;
mod violations;
mod watch;
mod window;

pub use alerts::AlertCounter;
pub use extract::Extractor;
pub use footprint::Footprint;
pub use violations::{MAX_VALUE_BYTES, MAX_VIOLATION_RECORDS, ViolationSettings};
pub use window::{
    CheckBuilder, CheckSpec, ClosedWindow, Configured, Processor, RecordCheckSpec, RecordSpec,
    TargetSpec, WindowLimits, parse_duration, result_id,
};
