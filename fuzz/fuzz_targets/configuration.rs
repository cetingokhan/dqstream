// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Fuzzes reading and checking a pipeline file with any bytes as its content.

#![no_main]

#[path = "../harness/configuration.rs"]
mod harness;

libfuzzer_sys::fuzz_target!(|content: &[u8]| {
    harness::run(content);
});
