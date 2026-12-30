// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Reads newline delimited JSON from a file and follows what is appended to it.
//!
//! The file is one lane, and the position of a record is its line number, counted from 0, so it
//! can be read again. A line counts once it ends with a newline. The file is expected to only
//! grow; one that turns out shorter than the saved position is refused, and one that is replaced or
//! cut short while it is read is reported.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use dqstream_sdk::{BoxFuture, Error, Flow, Record, RecordHandler, Source};
use serde::Deserialize;
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
};

/// How long a poll waits when there is nothing new.
const IDLE_WAIT: Duration = Duration::from_millis(200);

/// Bytes read from the file at a time. Each read of a `tokio` file is a trip to a thread pool,
/// so a small block makes the trip often.
const READ_BLOCK: usize = 256 * 1024;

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
    /// The path, to see whether it still leads to the file that is open.
    path: PathBuf,
    /// Which file is open, see [`identity`].
    identity: (u64, u64),
    /// The file was cut short. Stays set: it can grow again beyond the place that was read, and
    /// reading on there would start inside a line.
    cut_short: bool,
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
        let metadata = file
            .metadata()
            .map_err(|e| Error::Config(format!("cannot open '{}': {e}", config.path.display())))?;
        // Saving the position would replace the input.
        if let Some(position) = &config.position_file
            && [position.clone(), temporary(position)]
                .iter()
                .any(|written| same_file(written, &config.path))
        {
            return Err(Error::Config(format!(
                "position_file: it, or its temporary file, is the input '{}'",
                config.path.display()
            )));
        }
        let resume_at = match &config.position_file {
            Some(path) => committed_lines(path)?,
            None => 0,
        };
        Ok(Self {
            stream: config.path.display().to_string(),
            path: config.path,
            identity: identity(&metadata),
            cut_short: false,
            reader: BufReader::with_capacity(READ_BLOCK, fs::File::from_std(file)),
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

    /// Hands over the lines of the file, until `max` records or the end of the file.
    ///
    /// A line that lies in the block that was read is handed over from it; only one that goes
    /// beyond the block is collected in `self.line` first.
    ///
    /// The end of the file is also where a shortened input shows. Every line below `resume_at`
    /// was complete when an earlier run committed it, and a file that is only appended to keeps
    /// them, so a file that ends before them, counting only lines that end with a newline, is not
    /// the file that was read before. A line that is still being written is not complete and
    /// does not count. The rule can only fire at the first end of the file, as `next` is at
    /// `resume_at` or beyond from then on, so a file that grows later is never refused.
    ///
    /// May be cancelled at any time: what was read stays in `self.line`.
    ///
    /// # Arguments
    ///
    /// * `max` - most records to hand over.
    /// * `handler` - receives the records.
    ///
    /// # Returns
    ///
    /// How many records were handed over.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] if the file cannot be read, and [`Error::Permanent`] if a
    /// line is too long or the file has fewer lines than the position file says were committed.
    async fn read_lines(
        &mut self,
        max: usize,
        handler: &mut dyn RecordHandler,
    ) -> Result<usize, Error> {
        let mut count = 0;
        while count < max {
            let available = self
                .reader
                .fill_buf()
                .await
                .map_err(|e| Error::Transient(format!("cannot read '{}': {e}", self.stream)))?;
            if available.is_empty() {
                if self.next < self.resume_at {
                    return Err(self.shortened());
                }
                break;
            }
            let newline = memchr::memchr(b'\n', available);
            let take = newline.unwrap_or(available.len());
            if self.line.len() + take > MAX_LINE {
                return Err(Error::Permanent(format!(
                    "line {} of '{}' is longer than {MAX_LINE} bytes",
                    self.next, self.stream
                )));
            }
            if newline.is_some() && self.line.is_empty() {
                let line = &available[..take];
                match hand_over(handler, &mut self.next, self.resume_at, line) {
                    Some(handed) => count += handed,
                    // Not consumed, so the next poll finds the line where it is.
                    None => break,
                }
            } else {
                let before = self.line.len();
                self.line.extend_from_slice(&available[..take]);
                if newline.is_some() {
                    let handed = hand_over(handler, &mut self.next, self.resume_at, &self.line);
                    let Some(handed) = handed else {
                        // As before this block, which is not consumed.
                        self.line.truncate(before);
                        break;
                    };
                    count += handed;
                    self.line.clear();
                    // A line of megabytes does not keep its memory.
                    self.line.shrink_to(READ_BLOCK);
                }
            }
            self.reader.consume(take + usize::from(newline.is_some()));
        }
        Ok(count)
    }

    /// Finds out, once everything was read, whether the path still leads to the file that is open
    /// and the file did not get shorter. Otherwise nothing more would arrive, and nobody would
    /// know. A file that was only renamed is still read, for lines that are added late.
    ///
    /// It is a passing error although it does not pass, so that the pipeline is reported as
    /// retrying and is not started again by itself: with a position file it would then skip the
    /// first lines of the new file.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] if the file was replaced or cut short, or cannot be looked at.
    async fn check_replaced(&mut self) -> Result<(), Error> {
        if !self.cut_short {
            // Nothing is buffered, so this is how far the lines were read.
            let read = self.reader.get_mut().stream_position().await;
            let read =
                read.map_err(|e| Error::Transient(format!("cannot read '{}': {e}", self.stream)))?;
            let mut metadata = self.metadata().await?;
            if metadata.len() < read {
                // Perhaps it is being written again as a whole, with more at its end.
                tokio::time::sleep(IDLE_WAIT).await;
                metadata = self.metadata().await?;
            }
            if identity(&metadata) == self.identity {
                self.cut_short = metadata.len() < read;
                if !self.cut_short {
                    return Ok(());
                }
            }
        }
        Err(Error::Transient(format!(
            "'{}' was replaced or cut short, and what is in it now is not read; restart to \
             read it, and move the position file away first if there is one",
            self.stream
        )))
    }

    /// Looks at the file that the path leads to now.
    async fn metadata(&self) -> Result<std::fs::Metadata, Error> {
        fs::metadata(&self.path)
            .await
            .map_err(|e| Error::Transient(format!("cannot read '{}': {e}", self.stream)))
    }

    /// The refusal for an input that ends before the saved position.
    fn shortened(&self) -> Error {
        let position = self
            .position_file
            .as_ref()
            .map_or_else(String::new, |path| format!(" in '{}'", path.display()));
        Error::Permanent(format!(
            "'{}' has {} lines, but {} were committed{position}; the file was probably replaced \
             by a shorter one. To read it from the start, move the position file away",
            self.stream, self.next, self.resume_at
        ))
    }
}

/// Hands over the line numbered `*next`, unless it is blank or was committed by an earlier run,
/// and counts it. Returns how many records were handed over, 0 or 1, or `None` if the handler
/// did not take the record; then the line is not counted.
///
/// # Arguments
///
/// * `handler` - receives the record.
/// * `next` - the number of the line; counted on.
/// * `resume_at` - lines below this number were committed.
/// * `line` - the line without its newline.
fn hand_over(
    handler: &mut dyn RecordHandler,
    next: &mut u128,
    resume_at: u128,
    line: &[u8],
) -> Option<usize> {
    let handed = *next >= resume_at && !line.trim_ascii().is_empty();
    if handed && handler.record(Record::new(0, *next, Some(line))) == Flow::Stop {
        return None;
    }
    *next += 1;
    Some(usize::from(handed))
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

/// Whether both paths name one existing file, however they are spelled.
///
/// # Arguments
///
/// * `first` - a path.
/// * `second` - another.
fn same_file(first: &Path, second: &Path) -> bool {
    matches!(
        (first.canonicalize(), second.canonicalize()),
        (Ok(first), Ok(second)) if first == second
    )
}

/// Tells files apart, also when one takes the name of another.
///
/// # Arguments
///
/// * `metadata` - of the file.
#[cfg(unix)]
fn identity(metadata: &std::fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt as _;
    (metadata.dev(), metadata.ino())
}

/// The same for every file: only one that got shorter is noticed here.
///
/// # Arguments
///
/// * `metadata` - of the file.
#[cfg(not(unix))]
fn identity(_metadata: &std::fs::Metadata) -> (u64, u64) {
    (0, 0)
}

/// The folder that a file is in.
///
/// # Arguments
///
/// * `path` - the file; a bare name is in the working directory.
#[cfg(unix)]
fn folder(path: &Path) -> &Path {
    path.parent()
        .filter(|folder| !folder.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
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
    fn writes(&self) -> Vec<PathBuf> {
        self.position_file
            .iter()
            .flat_map(|path| [path.clone(), temporary(path)])
            .collect()
    }

    fn reads_from(&self) -> Option<String> {
        let path = self.path.canonicalize().ok()?;
        Some(path.display().to_string())
    }

    fn stream(&self) -> &str {
        &self.stream
    }

    fn memory_bound(&self, _lanes: usize) -> Option<usize> {
        // The read buffer. A line that does not fit in it is a record, which is not counted.
        Some(READ_BLOCK)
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
            if self.cut_short {
                tokio::time::sleep(IDLE_WAIT).await;
                return self.check_replaced().await.map(|()| 0);
            }
            let count = self.read_lines(max, handler).await?;
            if count == 0 && max > 0 {
                // With something left in the buffer, the handler took nothing.
                if self.reader.buffer().is_empty() {
                    self.check_replaced().await?;
                }
                tokio::time::sleep(IDLE_WAIT).await;
            }
            Ok(count)
        })
    }

    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if let Some((lane, _)) = positions.iter().find(|(lane, _)| *lane != 0) {
                return Err(Error::Permanent(format!("a file has no lane {lane}")));
            }
            let Some(position) = positions.iter().map(|(_, position)| *position).max() else {
                return Ok(());
            };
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
            fs::rename(&temporary, path).await.map_err(failed)?;
            // The rename is on disk only once the folder is.
            #[cfg(unix)]
            fs::File::open(folder(path))
                .await
                .map_err(failed)?
                .sync_all()
                .await
                .map_err(failed)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Write as _, num::NonZeroUsize};

    use dqstream_sdk::{Error, Flow, Record, RecordHandler, Source};

    use super::{FileSource, FileSourceConfig};
    use crate::test_dir::TestDir;

    #[derive(Default)]
    struct Seen(Vec<(u128, String)>);

    impl RecordHandler for Seen {
        fn record(&mut self, record: Record<'_>) -> Flow {
            let text = String::from_utf8_lossy(record.payload.expect("a line")).into_owned();
            self.0.push((record.position, text));
            Flow::Continue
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

    #[test]
    fn several_workers_cannot_share_a_file() {
        let directory = TestDir::new("shared");
        std::fs::write(directory.path("in.ndjson"), "{}\n").expect("written");
        let error = open(&directory, false)
            .share(NonZeroUsize::MIN)
            .expect_err("refused");
        assert!(matches!(error, Error::Config(_)), "{error:?}");
        assert!(
            error
                .to_string()
                .contains("each would read the whole stream"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn says_that_the_file_was_replaced_or_cut_short() {
        let directory = TestDir::new("replaced");
        let input = directory.path("in.ndjson");
        let changes: &[(&str, &dyn Fn())] = &[
            ("cut short", &|| {
                std::fs::write(&input, "c\n").expect("written");
            }),
            #[cfg(unix)]
            ("replaced", &|| {
                std::fs::rename(&input, directory.path("in.1")).expect("renamed");
                std::fs::write(&input, "c\nd\ne\n").expect("written");
            }),
        ];
        for (what, change) in changes {
            std::fs::write(&input, "a\nb\n").expect("written");
            let mut source = open(&directory, false);
            assert_eq!(poll(&mut source, 9).await, records(&[(0, "a"), (1, "b")]));
            assert_eq!(poll(&mut source, 9).await, records(&[]), "{what}");

            change();
            // Also after the file has grown beyond the place that was read.
            for more in ["", "and more\n"] {
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&input)
                    .expect("the file");
                write!(file, "{more}").expect("written");
                let error = source
                    .poll(9, &mut Seen::default())
                    .await
                    .expect_err("reported");
                assert!(matches!(error, Error::Transient(_)), "{what}: {error:?}");
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reads_what_is_added_late_to_a_renamed_file() {
        let directory = TestDir::new("renamed");
        let (input, renamed) = (directory.path("in.ndjson"), directory.path("in.1"));
        std::fs::write(&input, "a\n").expect("written");
        let mut source = open(&directory, false);
        assert_eq!(poll(&mut source, 9).await, records(&[(0, "a")]));
        std::fs::rename(&input, &renamed).expect("renamed");
        std::fs::write(&input, "new\n").expect("written");
        let reported = source.poll(9, &mut Seen::default()).await;
        assert!(matches!(reported, Err(Error::Transient(_))), "{reported:?}");

        std::fs::write(&renamed, "a\nlate\n").expect("written");
        assert_eq!(poll(&mut source, 9).await, records(&[(1, "late")]));
        let reported = source.poll(9, &mut Seen::default()).await;
        assert!(matches!(reported, Err(Error::Transient(_))), "{reported:?}");
    }

    // The clock is paused and moves on only while nothing else runs, so not while a file is read.
    #[tokio::test(start_paused = true)]
    async fn follows_a_file_that_is_written_again_with_more_at_its_end() {
        let directory = TestDir::new("rewritten");
        let input = directory.path("in.ndjson");
        std::fs::write(&input, "a\nb\n").expect("written");
        let mut source = open(&directory, false);
        assert_eq!(poll(&mut source, 9).await, records(&[(0, "a"), (1, "b")]));

        // Caught while it is empty.
        std::fs::write(&input, "").expect("written");
        let mut seen = Seen::default();
        let mut idle = source.poll(9, &mut seen);
        let caught = tokio::time::timeout(super::IDLE_WAIT / 4, &mut idle).await;
        assert!(caught.is_err(), "{caught:?}");
        std::fs::write(&input, "a\nb\nc\n").expect("written");
        assert!(matches!(idle.await, Ok(0)));

        assert_eq!(poll(&mut source, 9).await, records(&[(2, "c")]));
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
        source.commit(&[(0, 1)]).await.expect("committed");

        assert_eq!(
            poll(&mut open(&directory, true), 10).await,
            records(&[(2, "c")])
        );
        // Without a position file the whole file is read again.
        assert_eq!(poll(&mut open(&directory, false), 10).await.len(), 3);
    }

    #[tokio::test]
    async fn refuses_an_input_that_ends_before_the_committed_line() {
        let directory = TestDir::new("shortened");
        std::fs::write(directory.path("in.ndjson"), "a\nb\nc\nd\n").expect("written");
        let mut source = open(&directory, true);
        assert_eq!(poll(&mut source, 10).await.len(), 4);
        source.commit(&[(0, 3)]).await.expect("committed");

        // The file is replaced by one with two lines and a third that is not finished.
        std::fs::write(directory.path("in.ndjson"), "a\nb\nc").expect("written");
        let mut source = open(&directory, true);
        let refused = source
            .poll(10, &mut Seen::default())
            .await
            .expect_err("a refusal");
        assert!(matches!(refused, Error::Permanent(_)), "{refused}");
        let text = refused.to_string();
        assert!(text.contains("in.ndjson"), "{text}");
        assert!(text.contains("has 2 lines"), "{text}");
        assert!(text.contains("4 were committed"), "{text}");
        assert!(text.contains("move the position file away"), "{text}");
    }

    #[tokio::test]
    async fn accepts_an_input_that_ends_at_the_committed_line_and_grows_on() {
        let directory = TestDir::new("grows");
        std::fs::write(directory.path("in.ndjson"), "a\nb\n").expect("written");
        let mut source = open(&directory, true);
        assert_eq!(poll(&mut source, 10).await.len(), 2);
        source.commit(&[(0, 1)]).await.expect("committed");

        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(directory.path("in.ndjson"))
            .expect("opened");
        let mut source = open(&directory, true);
        assert_eq!(poll(&mut source, 10).await, []);
        writeln!(file, "c").expect("written");
        assert_eq!(poll(&mut source, 10).await, records(&[(2, "c")]));
    }

    #[cfg(unix)]
    #[test]
    fn finds_the_folder_of_a_file() {
        use std::path::Path;

        assert_eq!(super::folder(Path::new("a/position")), Path::new("a"));
        assert_eq!(super::folder(Path::new("position")), Path::new("."));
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

    #[tokio::test]
    async fn hands_over_lines_that_cross_the_blocks_it_reads() {
        let directory = TestDir::new("blocks");
        let long = "x".repeat(super::READ_BLOCK * 2 + 7);
        let text = format!("a\n{long}\nb\n{long}\n\nc");
        std::fs::write(directory.path("in.ndjson"), text).expect("written");
        let mut source = open(&directory, false);
        let seen = poll(&mut source, 10).await;
        assert_eq!(seen, records(&[(0, "a"), (1, &long), (2, "b"), (3, &long)]));
    }

    /// Takes every record only when it is offered for the second time.
    #[derive(Default)]
    struct Reluctant {
        refused: Option<u128>,
        seen: Seen,
    }

    impl RecordHandler for Reluctant {
        fn record(&mut self, record: Record<'_>) -> Flow {
            if self.refused.replace(record.position) == Some(record.position) {
                return self.seen.record(record);
            }
            Flow::Stop
        }
    }

    #[tokio::test]
    async fn a_line_that_is_not_taken_comes_again_wherever_it_lies() {
        let directory = TestDir::new("refused");
        // The second line goes beyond the first block, and the third beyond two more.
        let lines = [
            "a".to_string(),
            "b".repeat(super::READ_BLOCK),
            "c".repeat(2 * super::READ_BLOCK + 7),
            "d".to_string(),
        ];
        let text = format!("{}\n", lines.join("\n"));
        std::fs::write(directory.path("in.ndjson"), text).expect("written");
        let mut source = open(&directory, false);
        let mut handler = Reluctant::default();
        let mut taken = Vec::new();
        for _ in 0..=lines.len() {
            taken.push(source.poll(10, &mut handler).await.expect("a poll"));
        }
        // Each poll takes the line refused before, and is refused the next one.
        assert_eq!(taken, [0, 1, 1, 1, 1]);
        let expected: Vec<_> = (0..).zip(lines).collect();
        assert!(
            handler.seen.0 == expected,
            "other lines, or in another order"
        );
    }

    /// Time per line of a file of 200,000 lines of 1 KiB in the page cache. Run it with
    /// `cargo test --release -p dqstream_provider_standard -- --ignored file_read_speed --nocapture`.
    #[tokio::test]
    #[ignore = "a measurement, not a test"]
    async fn file_read_speed() {
        struct Count(usize);
        impl RecordHandler for Count {
            fn record(&mut self, record: Record<'_>) -> Flow {
                self.0 += std::hint::black_box(record.payload).map_or(0, <[u8]>::len);
                Flow::Continue
            }
        }

        const LINES: u32 = 200_000;
        let directory = TestDir::new("speed");
        let line = format!("{{\"pad\":\"{}\"}}\n", "x".repeat(1024 - 10));
        std::fs::write(directory.path("in.ndjson"), line.repeat(LINES as usize)).expect("written");
        let mut nanos = Vec::new();
        for _ in 0..7 {
            let mut source = open(&directory, false);
            let mut count = Count(0);
            let started = std::time::Instant::now();
            let mut lines = 0;
            while lines < LINES as usize {
                lines += source.poll(10_000, &mut count).await.expect("a poll");
            }
            nanos.push(started.elapsed().as_secs_f64() * 1e9 / f64::from(LINES));
        }
        nanos.sort_by(f64::total_cmp);
        println!(
            "file source: {:.0} ns per line (runs: {:.0} to {:.0})",
            nanos[3], nanos[0], nanos[6]
        );
    }
}
