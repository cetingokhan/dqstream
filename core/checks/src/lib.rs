// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Pluggable data quality checks module.
//!
//! This crate hosts data-quality check implementations.
//! Add new checks by implementing [`dqstream_common::Check`] and
//! registering them in the server check factory.
