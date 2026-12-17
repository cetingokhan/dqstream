// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Repository automation, run as `cargo xtask <step>...`.
//!
//! This is the single definition of each check: contributors, the dev container
//! (`./dqdev`) and CI all run the steps listed here.

mod arch;
mod site;

use std::{env, path::Path, process::Command, process::ExitCode};

const USAGE: &str = "usage: cargo xtask <step>... [-- <test arguments>]

steps:
  arch     providers are compiled in: no loadable libraries, no opting out of lints
  fmt      check formatting
  format   rewrite files with rustfmt
  clippy   lint, with warnings as errors
  test     unit tests
  doc      API documentation, with warnings as errors
  it       integration tests, which need Kafka (KAFKA_BOOTSTRAP_SERVERS)
  deny     licenses and security advisories (needs cargo-deny)
  site     the website in target/site, with its links checked (needs mdbook)
  bench    speed and memory measurements, see docs/benchmarks.md
  check    arch, fmt, clippy, test, doc, deny and site
  all      check and it";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Arch,
    Fmt,
    Format,
    Clippy,
    Test,
    Doc,
    Integration,
    Deny,
    Site,
    Bench,
}

impl Step {
    const CHECK: [Self; 7] = [
        Self::Arch,
        Self::Fmt,
        Self::Clippy,
        Self::Test,
        Self::Doc,
        Self::Deny,
        Self::Site,
    ];

    /// Arguments for cargo; empty for the steps that xtask runs itself.
    fn cargo_args(self) -> &'static [&'static str] {
        match self {
            Self::Arch | Self::Site => &[],
            Self::Fmt => &["fmt", "--all", "--check"],
            Self::Format => &["fmt", "--all"],
            Self::Clippy => &[
                "clippy",
                "--workspace",
                "--all-targets",
                "--locked",
                "--",
                "-D",
                "warnings",
            ],
            Self::Test => &["test", "--workspace", "--locked"],
            Self::Doc => &["doc", "--workspace", "--no-deps", "--locked"],
            // Integration tests are marked `#[ignore]`, so `cargo test` works without Kafka.
            Self::Integration => &["test", "--workspace", "--locked", "--", "--ignored"],
            Self::Deny => &["deny", "check"],
            Self::Bench => &[
                "run",
                "--release",
                "--locked",
                "--package",
                "dqstream_bench",
                "--",
            ],
        }
    }

    /// Arguments after `--` on the command line, adapted to what this step accepts.
    fn extra_args(self, test_args: &[String]) -> Vec<&str> {
        let mut extra: Vec<&str> = test_args.iter().map(String::as_str).collect();
        match self {
            Self::Test if !extra.is_empty() => extra.insert(0, "--"),
            Self::Test | Self::Integration | Self::Bench => {}
            Self::Arch
            | Self::Doc
            | Self::Fmt
            | Self::Format
            | Self::Clippy
            | Self::Deny
            | Self::Site => {
                extra.clear();
            }
        }
        extra
    }
}

/// Splits the command line into the steps to run and the arguments for the tests.
fn parse(args: &[String]) -> Result<(Vec<Step>, &[String]), String> {
    let split = args.iter().position(|arg| arg == "--");
    let (names, test_args) = match split {
        Some(at) => (&args[..at], &args[at + 1..]),
        None => (args, &args[args.len()..]),
    };

    let mut steps = Vec::new();
    for name in names {
        match name.as_str() {
            "arch" => steps.push(Step::Arch),
            "fmt" => steps.push(Step::Fmt),
            "format" => steps.push(Step::Format),
            "clippy" => steps.push(Step::Clippy),
            "test" => steps.push(Step::Test),
            "doc" => steps.push(Step::Doc),
            "it" => steps.push(Step::Integration),
            "deny" => steps.push(Step::Deny),
            "site" => steps.push(Step::Site),
            "bench" => steps.push(Step::Bench),
            "check" => steps.extend(Step::CHECK),
            "all" => {
                steps.extend(Step::CHECK);
                steps.push(Step::Integration);
            }
            unknown => return Err(format!("unknown step '{unknown}'")),
        }
    }

    if steps.is_empty() {
        return Err("no step given".to_string());
    }
    Ok((steps, test_args))
}

fn run(step: Step, test_args: &[String]) -> Result<(), String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if step == Step::Arch {
        eprintln!("\n==> architecture check");
        return arch::check(&root);
    }
    if step == Step::Site {
        eprintln!("\n==> website");
        return site::build(&root);
    }
    if step == Step::Bench {
        // The benchmarks start the engine, so it has to be there.
        let build = ["build", "--release", "--locked", "--package", "dqstream"];
        cargo(&root, step, &build)?;
    }
    cargo(
        &root,
        step,
        &[step.cargo_args(), &step.extra_args(test_args)].concat(),
    )
}

fn cargo(root: &Path, step: Step, args: &[&str]) -> Result<(), String> {
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());

    eprintln!("\n==> cargo {}", args.join(" "));
    let mut command = Command::new(cargo);
    if step == Step::Doc {
        // A broken reference in a doc comment is only a warning otherwise.
        command.env("RUSTDOCFLAGS", "-D warnings");
    }
    let status = command
        .args(args)
        .current_dir(root)
        .status()
        .map_err(|e| format!("could not start cargo: {e}"))?;

    if status.success() {
        Ok(())
    } else {
        Err(format!("step {step:?} failed ({status})"))
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let (steps, test_args) = match parse(&args) {
        Ok(parsed) => parsed,
        Err(error) => {
            eprintln!("error: {error}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    for step in steps {
        if let Err(error) = run(step, test_args) {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::{Step, parse};

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn all_is_check_followed_by_integration() {
        let line = args("all");
        let (steps, test_args) = parse(&line).expect("a valid command line");
        assert_eq!(steps.len(), 8);
        assert_eq!(steps.last(), Some(&Step::Integration));
        assert_eq!(test_args, &[] as &[String]);
    }

    #[test]
    fn arguments_after_the_separator_go_to_the_tests_only() {
        let line = args("clippy test -- rejects");
        let (_, test_args) = parse(&line).expect("a valid command line");
        assert_eq!(Step::Test.extra_args(test_args), ["--", "rejects"]);
        assert_eq!(Step::Integration.extra_args(test_args), ["rejects"]);
        assert_eq!(Step::Clippy.extra_args(test_args), Vec::<&str>::new());
    }

    #[test]
    fn unknown_and_empty_command_lines_are_errors() {
        assert!(parse(&args("deploy")).is_err());
        assert!(parse(&[]).is_err());
    }
}
