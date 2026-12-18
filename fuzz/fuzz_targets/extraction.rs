// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Fuzzes field extraction with any bytes as the payload.

#![no_main]

#[path = "../harness/extraction.rs"]
mod harness;

libfuzzer_sys::fuzz_target!(|payload: &[u8]| harness::run(payload));
