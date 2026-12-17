// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The command line of a DQStream binary.

use std::path::PathBuf;

/// What `--help` and a refused command line print.
pub(crate) const USAGE: &str = "usage: dqstream [check] [--config <file>]
       dqstream --version | --help

Without a command, runs the pipelines until Ctrl+C or SIGTERM.

  check              check the configuration and the pipelines, then exit
  --config <file>    read this file instead of ./config.toml
  --version          print the version
  --help             print this help";

/// What the program is asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Command {
    /// Run the pipelines.
    Run,
    /// Build the pipelines without reading anything, then exit.
    Check,
    /// Print the version.
    Version,
    /// Print [`USAGE`].
    Help,
}

/// A parsed command line.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Arguments {
    /// What to do.
    pub command: Command,
    /// The configuration file named on the command line; it has to exist.
    pub config: Option<PathBuf>,
}

/// Reads the command line.
///
/// # Arguments
///
/// * `args` - the command line without the program name.
///
/// # Errors
///
/// Returns what is wrong with it.
pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Arguments, String> {
    let mut parsed = Arguments {
        command: Command::Run,
        config: None,
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "check" if parsed.command == Command::Run => parsed.command = Command::Check,
            "--version" | "-V" => parsed.command = Command::Version,
            "--help" | "-h" => parsed.command = Command::Help,
            "--config" => {
                let file = args.next().ok_or("--config needs a file")?;
                parsed.config = Some(file.into());
            }
            other => match other.strip_prefix("--config=") {
                Some(file) => parsed.config = Some(file.into()),
                None => return Err(format!("unknown argument '{other}'")),
            },
        }
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{Command, parse};

    fn line(text: &str) -> Vec<String> {
        text.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn runs_without_arguments() {
        let parsed = parse(line("")).expect("valid");
        assert_eq!((parsed.command, parsed.config), (Command::Run, None));
    }

    #[test]
    fn takes_a_command_and_a_configuration_file() {
        for text in ["check --config a.toml", "--config=a.toml check"] {
            let parsed = parse(line(text)).expect(text);
            assert_eq!(parsed.command, Command::Check);
            assert_eq!(parsed.config.as_deref(), Some(Path::new("a.toml")));
        }
    }

    #[test]
    fn refuses_what_it_does_not_know() {
        for text in ["run", "--verbose", "--config", "check check"] {
            assert!(parse(line(text)).is_err(), "{text}");
        }
    }
}
