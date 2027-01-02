// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The DQStream engine. Add providers to it and run it:
//!
//! ```no_run
//! # struct MyProvider;
//! # impl dqstream_sdk::Provider for MyProvider {
//! #     fn name(&self) -> &'static str { "mine" }
//! #     fn register(&self, _: &mut dqstream_sdk::Registry) -> Result<(), dqstream_sdk::Error> { Ok(()) }
//! # }
//! fn main() -> std::process::ExitCode {
//!     dqstream_server::Engine::builder().provider(&MyProvider).run()
//! }
//! ```

pub mod bootstrap;
mod budget;
mod cli;
/// The configuration files.
pub mod config;
mod connections;
mod engine;
pub mod extras;
mod filter;
pub mod health;
mod metrics;
#[cfg(test)]
mod moves;
pub mod pipeline;
mod profile;
mod publisher;
pub mod state;
mod variables;

pub use engine::{Engine, EngineBuilder, Running};
