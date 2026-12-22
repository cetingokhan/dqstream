// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A DQStream binary with the standard provider and one of its own. It takes the same command
//! line and files as `dqstream`.

use std::process::ExitCode;

use dqstream_example_custom_build::ExampleProvider;
use dqstream_provider_standard::StandardProvider;
use dqstream_server::Engine;

fn main() -> ExitCode {
    Engine::builder()
        .provider(&StandardProvider)
        .provider(&ExampleProvider)
        .run()
}
