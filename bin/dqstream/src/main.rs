// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary: the engine with the official providers.

use std::process::ExitCode;

use dqstream_provider_kafka::KafkaProvider;
use dqstream_provider_standard::StandardProvider;
use dqstream_server::Engine;

fn main() -> ExitCode {
    Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        .run()
}
