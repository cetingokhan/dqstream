// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable data quality checks module.
//!
//! This crate hosts data-quality check implementations.
//! Add new checks by implementing the `Check` trait of `dqstream_sdk` and
//! registering them through a provider.
