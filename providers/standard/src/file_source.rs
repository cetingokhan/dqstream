// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Reads newline delimited JSON from a file and follows what is appended to it.
//!
//! The file is one lane, and the position of a record is its line number, counted from 0, so it
//! can be read again. A line counts once it ends with a newline. The file is expected to only
//! grow.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use dqstream_sdk::{BoxFuture, Error, Record, RecordHandler, Source};
use serde::Deserialize;
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
};

/// How long a poll waits when there is nothing new.
const IDLE_WAIT: Duration = Duration::from_millis(200);

/// Longest line that is accepted, so that memory use stays bounded.
const MAX_LINE: usize = 16 * 1024 * 1024;

/// Settings of a `kind: file` source.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSourceConfig {
    /// The file to read.
    pub path: PathBuf,
    /// Where to keep the last committed line number. Without it, a restart reads the file from
    /// its beginning.
    #[serde(default)]
    pub position_file: Option<PathBuf>,
}

/// Reads newline delimited JSON from a file.
#[derive(Debug)]
pub struct FileSource {
    /// The path, as results report it.
    stream: String,
    /// The file, read line by line.
    reader: BufReader<fs::File>,
    /// Where the last committed line number is kept, if anywhere.
    position_file: Option<PathBuf>,
    /// The line being read; kept across polls while it has no newline yet.
    line: Vec<u8>,
    /// Number of the line being read.
    next: u128,
    /// Lines below this number were committed by an earlier run.
    resume_at: u128,
    /// The position file was found to be writable.
    probed: bool,
}

impl FileSource {
    /// Opens the file and finds where an earlier run stopped.
    ///
    /// # Arguments
    ///
    /// * `config` - the file to read and where to keep the position.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the file cannot be opened or the position file cannot be
    /// read.
    pub fn new(config: FileSourceConfig) -> Result<Self, Error> {
        let file = std::fs::File::open(&config.path)
            .map_err(|e| Error::Config(format!("cannot open '{}': {e}", config.path.display())))?;
        let resume_at = match &config.position_file {
            Some(path) => committed_lines(path)?,
            None => 0,
        };
        Ok(Self {
            stream: config.path.display().to_string(),
            reader: BufReader::new(fs::File::from_std(file)),
            position_file: config.position_file,
            line: Vec::new(),
            next: 0,
            resume_at,
            probed: false,
        })
    }

    /// Creates and removes the temporary file of the position file, so that a place that cannot
    /// be written to stops the pipeline before it reads anything, not at the first commit. Not
    /// done by [`FileSource::new`], which `dqstream check` calls next to a running instance.
    fn probe(&self) -> Result<(), Error> {
        let Some(path) = &self.position_file else {
            return Ok(());
        };
        let temporary = temporary(path);
        create_fresh(&temporary)
            .and_then(|_| std::fs::remove_file(&temporary))
            .map_err(|e| Error::Permanent(format!("cannot write '{}': {e}", path.display())))
    }

    /// Reads on until a whole line is in `self.line`; `false` at the end of the file.
    ///
    /// May be cancelled at any time: what was read stays in `self.line`.
    async fn read_line(&mut self) -> Result<bool, Error> {
        loop {
            let available = self
                .reader
                .fill_buf()
                .await
                .map_err(|e| Error::Transient(format!("cannot read '{}': {e}", self.stream)))?;
            if available.is_empty() {
                return Ok(false);
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let take = newline.unwrap_or(available.len());
            if self.line.len() + take > MAX_LINE {
                return Err(Error::Permanent(format!(
                    "line {} of '{}' is longer than {MAX_LINE} bytes",
                    self.next, self.stream
                )));
            }
            self.line.extend_from_slice(&available[..take]);
            self.reader.consume(take + usize::from(newline.is_some()));
            if newline.is_some() {
                return Ok(true);
            }
        }
    }
}

/// The temporary file that a new position is written to before it replaces the old one.
///
/// # Arguments
///
/// * `path` - the position file.
fn temporary(path: &Path) -> PathBuf {
    let mut temporary = path.to_path_buf().into_os_string();
    temporary.push(".tmp");
    temporary.into()
}

/// A new, empty file at `path`. What is there is removed, not written to, so that a link left
/// at that place is not followed.
///
/// # Arguments
///
/// * `path` - the file to create.
fn create_fresh(path: &Path) -> std::io::Result<std::fs::File> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

/// The number of lines an earlier run is done with.
///
/// # Arguments
///
/// * `path` - the position file; a missing one means nothing was committed.
fn committed_lines(path: &PathBuf) -> Result<u128, Error> {
    let refuse = |reason: String| Error::Config(format!("'{}': {reason}", path.display()));
    match std::fs::read_to_string(path) {
        Ok(text) => text
            .trim()
            .parse::<u128>()
            .map(|last| last.saturating_add(1))
            .map_err(|e| refuse(format!("not a line number: {e}"))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(refuse(e.to_string())),
    }
}

impl Source for FileSource {
    fn stream(&self) -> &str {
        &self.stream
    }

    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            if !self.probed {
                self.probe()?;
                self.probed = true;
            }
            let mut count = 0;
            while count < max && self.read_line().await? {
                // Blank lines and committed lines keep their numbers but are not handed over.
                if self.next >= self.resume_at && !self.line.trim_ascii().is_empty() {
                    handler.record(Record {
                        lane: 0,
                        position: self.next,
                        timestamp_ms: None,
                        payload: &self.line,
                    });
                    count += 1;
                }
                self.next += 1;
                self.line.clear();
            }
            if count == 0 && max > 0 {
                tokio::time::sleep(IDLE_WAIT).await;
            }
            Ok(count)
        })
    }

    fn commit(&mut self, lane: u32, position: u128) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if lane != 0 {
                return Err(Error::Permanent(format!("a file has no lane {lane}")));
            }
            let Some(path) = &self.position_file else {
                return Ok(());
            };
            let failed = |e: std::io::Error| {
                Error::Transient(format!("cannot write '{}': {e}", path.display()))
            };
            // Replaced in one step, so that a crash cannot leave half a number.
            let temporary = temporary(path);
            let mut file = fs::File::from_std(create_fresh(&temporary).map_err(failed)?);
            file.write_all(position.to_string().as_bytes())
                .await
                .map_err(failed)?;
            file.sync_all().await.map_err(failed)?;
            drop(file);
            fs::rename(&temporary, path).await.map_err(failed)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use dqstream_sdk::{Record, RecordHandler, Source};

    use super::{FileSource, FileSourceConfig};
    use crate::test_dir::TestDir;

    #[derive(Default)]
    struct Seen(Vec<(u128, String)>);

    impl RecordHandler for Seen {
        fn record(&mut self, record: Record<'_>) {
            let text = String::from_utf8_lossy(record.payload).into_owned();
            self.0.push((record.position, text));
        }
    }

    async fn poll(source: &mut FileSource, max: usize) -> Vec<(u128, String)> {
        let mut seen = Seen::default();
        let count = source.poll(max, &mut seen).await.expect("a poll");
        assert_eq!(count, seen.0.len());
        seen.0
    }

    fn records(of: &[(u128, &str)]) -> Vec<(u128, String)> {
        of.iter().map(|(p, t)| (*p, (*t).to_string())).collect()
    }

    fn open(directory: &TestDir, position_file: bool) -> FileSource {
        FileSource::new(FileSourceConfig {
            path: directory.path("in.ndjson"),
            position_file: position_file.then(|| directory.path("position")),
        })
        .expect("a source")
    }

    #[tokio::test]
    async fn numbers_lines_and_follows_the_file() {
        let directory = TestDir::new("follow");
        let mut file = std::fs::File::create(directory.path("in.ndjson")).expect("a file");
        write!(file, "a\n\n  \nb\nhal").expect("written");
        let mut source = open(&directory, false);

        assert_eq!(poll(&mut source, 1).await, records(&[(0, "a")]));
        assert_eq!(poll(&mut source, 10).await, records(&[(3, "b")]));
        assert_eq!(poll(&mut source, 10).await, []);

        write!(file, "f\nc\n").expect("written");
        assert_eq!(
            poll(&mut source, 10).await,
            records(&[(4, "half"), (5, "c")])
        );
    }

    #[tokio::test]
    async fn a_restart_continues_after_the_committed_line() {
        let directory = TestDir::new("resume");
        std::fs::write(directory.path("in.ndjson"), "a\nb\nc\n").expect("written");

        let mut source = open(&directory, true);
        assert_eq!(poll(&mut source, 10).await.len(), 3);
        source.commit(0, 1).await.expect("committed");

        assert_eq!(
            poll(&mut open(&directory, true), 10).await,
            records(&[(2, "c")])
        );
        // Without a position file the whole file is read again.
        assert_eq!(poll(&mut open(&directory, false), 10).await.len(), 3);
    }

    #[test]
    fn refuses_a_missing_file_and_a_broken_position() {
        let directory = TestDir::new("refuse");
        let missing = FileSourceConfig {
            path: directory.path("no-such-file"),
            position_file: None,
        };
        assert!(FileSource::new(missing).is_err());

        std::fs::write(directory.path("in.ndjson"), "").expect("written");
        std::fs::write(directory.path("position"), "seven").expect("written");
        let broken = FileSourceConfig {
            path: directory.path("in.ndjson"),
            position_file: Some(directory.path("position")),
        };
        assert!(FileSource::new(broken).is_err());
    }

    #[tokio::test]
    async fn refuses_a_position_file_that_cannot_be_written() {
        let directory = TestDir::new("unwritable");
        std::fs::write(directory.path("in.ndjson"), "").expect("written");
        let config = FileSourceConfig {
            path: directory.path("in.ndjson"),
            position_file: Some(directory.path("no-such-folder/position")),
        };
        let mut source = FileSource::new(config).expect("a source");
        let refused = source
            .poll(10, &mut Seen::default())
            .await
            .expect_err("a refusal");
        assert!(refused.to_string().contains("cannot write"), "{refused}");
    }
}
