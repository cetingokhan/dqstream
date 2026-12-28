// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The interfaces between DQStream and its providers.
//!
//! A provider is a crate that implements some of these traits and registers them through
//! [`Provider`]. It is compiled into the binary; DQStream never loads code at run time.
//! This crate knows no external system.

mod check;
#[cfg(feature = "conformance")]
pub mod conformance;
mod error;
mod notifier;
mod output;
mod registry;
mod result;
mod source;

pub use check::{
    Check, MAX_OBJECT_NAMES, MAX_RECORD_FIELDS, ObjectKeys, ObjectRequest, Observation, Outcome,
    RecordCheck, RecordObservation, RecordVerdict, Value,
};
pub use error::Error;
pub use notifier::Notifier;
pub use output::Output;
pub use registry::{Factory, Provider, RecordCheckFactory, Registry, Settings};
pub use result::{
    AlertState, CheckId, CheckResult, CloseReason, RESULT_SCHEMA_VERSION, Records, Severity,
    Status, Violation, Violations, Window,
};
pub use source::{Flow, Headers, Record, RecordHandler, Source};

use std::{future::Future, pin::Pin};

/// The future returned by the asynchronous methods, so that the traits can be trait objects.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
