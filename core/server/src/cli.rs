// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The command line of a DQStream binary.

use std::path::PathBuf;

use crate::profile;

/// What `--help` and a refused command line print.
pub(crate) const USAGE: &str = "usage: dqstream [check] [--config <file>]
       dqstream profile <source file> [--records <number>] [--output <folder>]
       dqstream --version | --help

Without a command, runs the pipelines until Ctrl+C or SIGTERM.

  check              check the configuration and the pipelines, then exit
  profile            sample a stream and propose a pipeline file and a baseline
  --config <file>    read this file instead of ./config.toml
  --records <number> the most records that profile reads; 10000 if not set
  --output <folder>  where profile writes its files; ./profile if not set
  --version          print the version
  --help             print this help";

/// What the program is asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    /// Run the pipelines.
    Run,
    /// Build the pipelines without reading anything, then exit.
    Check,
    /// Sample a stream and propose a pipeline.
    Profile(profile::Options),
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
    let mut args = args.into_iter().peekable();
    if args.next_if(|arg| arg == "profile").is_some() {
        return profile(args);
    }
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

/// Most records a profile reads if the command line does not say.
const PROFILE_RECORDS: u64 = 10_000;

/// Reads what follows `profile`.
///
/// # Arguments
///
/// * `args` - the rest of the command line.
///
/// # Errors
///
/// Returns what is wrong with it.
fn profile(mut args: impl Iterator<Item = String>) -> Result<Arguments, String> {
    let mut source = None;
    let mut records = PROFILE_RECORDS;
    let mut output = PathBuf::from("profile");
    while let Some(arg) = args.next() {
        let (name, mut value) = match arg.split_once('=') {
            Some((name, value)) if name.starts_with("--") => (name, Some(value.to_string())),
            _ => (arg.as_str(), None),
        };
        let mut value = |what: &str| {
            let value = value.take().or_else(|| args.next());
            value.ok_or(format!("{name} needs {what}"))
        };
        match name {
            "--records" => {
                records = value("a number")?
                    .parse()
                    .ok()
                    .filter(|records| *records > 0)
                    .ok_or("--records needs a whole number above 0")?;
            }
            "--output" => output = value("a folder")?.into(),
            file if source.is_none() && !file.starts_with('-') => source = Some(file.into()),
            other => return Err(format!("unknown argument '{other}' for profile")),
        }
    }
    Ok(Arguments {
        command: Command::Profile(profile::Options {
            source: source.ok_or("profile needs the file with the settings of the source")?,
            records,
            output,
        }),
        config: None,
    })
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

    #[test]
    fn reads_what_to_profile() {
        let options = |args: &[&str]| match parse(args.iter().map(ToString::to_string))?.command {
            Command::Profile(options) => Ok::<_, String>(options),
            other => panic!("not a profile but {other:?}"),
        };
        let usual = options(&["profile", "source.yaml"]).expect("valid");
        assert_eq!(
            (usual.source, usual.records),
            ("source.yaml".into(), 10_000)
        );
        assert_eq!(usual.output, std::path::PathBuf::from("profile"));

        let args = ["profile", "--records=5", "source.yaml", "--output", "out"];
        let all = options(&args).expect("valid");
        assert_eq!((all.records, all.output), (5, "out".into()));

        for (args, problem) in [
            (&["profile"][..], "needs the file"),
            (&["profile", "a", "b"], "unknown argument 'b'"),
            (&["profile", "a", "--records", "0"], "above 0"),
            (&["profile", "a", "--output"], "needs a folder"),
            (
                &["profile", "a", "--config", "b"],
                "unknown argument '--config'",
            ),
        ] {
            let error = parse(args.iter().map(ToString::to_string)).expect_err("refused");
            assert!(error.contains(problem), "{error}");
        }
    }
}
