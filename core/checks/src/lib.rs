// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable data quality checks module.
//!
//! Provides the [`Check`] trait and built-in implementations for
//! various data quality validations: PSI drift detection, schema
//! validation, statistical outlier detection, null ratio analysis, etc.
//!
//! New checks are added by implementing [`dqstream_common::Check`]
//! and registering them in the pipeline.
