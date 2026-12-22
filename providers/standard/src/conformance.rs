// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The file source and output, and the HTTP output, against the conformance kit of the SDK.

use dqstream_sdk::{
    BoxFuture, CheckResult, Error, Output, Source,
    conformance::{ErrorClass, OutputFixture, SourceFixture, Unusable, check_output, check_source},
};

use crate::{
    FileOutput, FileOutputConfig, FileSource, FileSourceConfig, HttpOutput,
    http_server::{Server, config},
    test_dir::TestDir,
};

/// Lines 0, 1, 3 and 4 hold a record; line 2 is blank.
struct Input {
    directory: TestDir,
}

impl Input {
    fn new() -> Self {
        let directory = TestDir::new("conformance-source");
        std::fs::write(
            directory.path("in.ndjson"),
            "{\"n\":0}\n{\"n\":1}\n\n{\"n\":3}\n{\"n\":4}\n",
        )
        .expect("written");
        Self { directory }
    }

    fn config(&self, input: &str, position_file: &str) -> FileSourceConfig {
        FileSourceConfig {
            path: self.directory.path(input),
            position_file: Some(self.directory.path(position_file)),
        }
    }

    fn broken(config: FileSourceConfig, expected: ErrorClass) -> Unusable<Box<dyn Source>> {
        Unusable {
            expected,
            opened: FileSource::new(config).map(|source| Box::new(source) as Box<dyn Source>),
        }
    }
}

impl SourceFixture for Input {
    fn open(&self) -> Result<Box<dyn Source>, Error> {
        let source = FileSource::new(self.config("in.ndjson", "position"))?;
        Ok(Box::new(source))
    }

    fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
        vec![(0, vec![0, 1, 3, 4])]
    }

    /// The file source has no transient error that can be made cheaply: its own tests cover
    /// what it reads and writes.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Source>>> {
        let directory = &self.directory;
        std::fs::write(directory.path("broken-position"), "seven").expect("written");
        // Five lines were read before, and this file has four.
        std::fs::write(directory.path("short.ndjson"), "{}\n{}\n{}\n{}\n").expect("written");
        std::fs::write(directory.path("short-position"), "4").expect("written");
        vec![
            Self::broken(self.config("no-such-file", "position"), ErrorClass::Config),
            Self::broken(
                self.config("in.ndjson", "broken-position"),
                ErrorClass::Config,
            ),
            Self::broken(
                self.config("in.ndjson", "no-such-folder/position"),
                ErrorClass::Permanent,
            ),
            Self::broken(
                self.config("short.ndjson", "short-position"),
                ErrorClass::Permanent,
            ),
        ]
    }
}

#[tokio::test]
async fn the_file_source_passes_the_conformance_kit() {
    check_source(Input::new).await;
}

/// A results file that is read back from disk.
struct Results {
    directory: TestDir,
}

impl Results {
    fn new() -> Self {
        Self {
            directory: TestDir::new("conformance-output"),
        }
    }
}

impl OutputFixture for Results {
    fn open(&self) -> Result<Box<dyn Output>, Error> {
        let output = FileOutput::new(FileOutputConfig {
            path: self.directory.path("results.ndjson"),
        })?;
        Ok(Box::new(output))
    }

    fn stored(&self, _at_least: usize) -> BoxFuture<'_, Vec<CheckResult>> {
        // On disk before `publish` returns, so there is nothing to wait for.
        Box::pin(async move {
            std::fs::read_to_string(self.directory.path("results.ndjson"))
                .expect("a results file")
                .lines()
                .map(|line| serde_json::from_str(line).expect("a result"))
                .collect()
        })
    }

    /// The file output has no other error that can be made cheaply: its own tests cover a write
    /// that fails.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Output>>> {
        std::fs::write(self.directory.path("notes.txt"), "notes\nmore").expect("written");
        let notes = FileOutput::new(FileOutputConfig {
            path: self.directory.path("notes.txt"),
        });
        vec![Unusable {
            expected: ErrorClass::Config,
            opened: notes.map(|output| Box::new(output) as Box<dyn Output>),
        }]
    }
}

#[tokio::test]
async fn the_file_output_passes_the_conformance_kit() {
    check_output(Results::new).await;
}

/// A receiver that keeps what it accepted.
struct Receiver {
    server: Server,
}

impl Receiver {
    fn new() -> Self {
        Self {
            server: Server::start(&[]),
        }
    }

    fn output(url: &str) -> Result<Box<dyn Output>, Error> {
        HttpOutput::new(&config(url)).map(|output| Box::new(output) as Box<dyn Output>)
    }
}

impl OutputFixture for Receiver {
    fn open(&self) -> Result<Box<dyn Output>, Error> {
        Self::output(&self.server.url())
    }

    fn stored(&self, _at_least: usize) -> BoxFuture<'_, Vec<CheckResult>> {
        // Kept before the receiver answers, so there is nothing to wait for.
        Box::pin(async move { self.server.stored() })
    }

    fn unusable(&self) -> Vec<Unusable<Box<dyn Output>>> {
        let refusing = Server::start(&[401]);
        let busy = Server::start(&[503]);
        vec![
            Unusable {
                expected: ErrorClass::Config,
                opened: Self::output("ftp://example.com/results"),
            },
            Unusable {
                expected: ErrorClass::Permanent,
                opened: Self::output(&refusing.url()),
            },
            Unusable {
                expected: ErrorClass::Transient,
                opened: Self::output(&busy.url()),
            },
        ]
    }
}

#[tokio::test]
async fn the_http_output_passes_the_conformance_kit() {
    check_output(Receiver::new).await;
}
