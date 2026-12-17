// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Measurements under the reference load of the project plan: 5 fields, 1 KiB records,
//! 3 partitions. Run with `cargo xtask bench`; see `docs/benchmarks.md`.

mod core_speed;
mod engine_memory;
mod records;

use std::process::ExitCode;

/// Printed for arguments that are not understood.
const USAGE: &str = "usage: cargo xtask bench [-- core | engine]

  core    time per record of extraction and checks, without Kafka
  engine  peak memory and throughput of the dqstream binary, against the Kafka at
          KAFKA_BOOTSTRAP_SERVERS (default localhost:9092); writes about 5 GB to it
  (none)  both";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let outcome = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => core_speed::run().and_then(|()| engine_memory::run()),
        ["core"] => core_speed::run(),
        ["engine"] => engine_memory::run(),
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}
