// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Appends results to a file, one JSON object per line.

use std::{
    io::{Read as _, Seek as _, SeekFrom},
    path::{Path, PathBuf},
};

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
use serde::Deserialize;
use tokio::{fs, io::AsyncWriteExt};

/// Settings of a `kind: file` sink.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileOutputConfig {
    /// The file to append to; created if it does not exist.
    pub path: PathBuf,
}

/// Appends results to a file.
#[derive(Debug)]
pub struct FileOutput {
    /// The results file.
    path: PathBuf,
    /// Open for appending, from the first publish on.
    file: Option<fs::File>,
}

impl FileOutput {
    /// Looks at the results file without touching it; it is created or repaired at the first
    /// publish, so that `dqstream check` can run next to a running pipeline.
    ///
    /// # Arguments
    ///
    /// * `config` - the file to append to.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the file cannot be appended to, or does not look like a
    /// results file.
    pub fn new(config: FileOutputConfig) -> Result<Self, Error> {
        usable(&config.path)
            .map_err(|e| Error::Config(format!("cannot open '{}': {e}", config.path.display())))?;
        Ok(Self {
            path: config.path,
            file: None,
        })
    }

    /// Appends the lines and waits until they are on disk; on failure the file is cut back.
    ///
    /// # Arguments
    ///
    /// * `lines` - complete lines, each ending with a newline.
    async fn append(&mut self, lines: &[u8]) -> std::io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            closed => closed.insert(fs::File::from_std(open(&self.path)?)),
        };
        let before = file.metadata().await?.len();
        let written = async {
            file.write_all(lines).await?;
            file.flush().await?;
            // Positions are committed next, so the results must survive a crash.
            file.sync_data().await
        }
        .await;
        if written.is_err() {
            // Do not leave half a line for the next attempt to continue.
            let _ = file.set_len(before).await;
        }
        written
    }
}

/// Fails if [`open`] would, as far as that can be told without creating or changing anything.
///
/// # Arguments
///
/// * `path` - the results file.
fn usable(path: &Path) -> std::io::Result<()> {
    match std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(path)
    {
        Ok(mut file) => complete_length(&mut file).map(|_| ()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::metadata(folder(path)).map(|_| ())
        }
        Err(e) => Err(e),
    }
}

/// Opens the file for appending, after removing a line that a crash left unfinished. Its window
/// was never committed, so it is written again.
///
/// # Arguments
///
/// * `path` - the results file; created if it does not exist.
fn open(path: &Path) -> std::io::Result<std::fs::File> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let complete = complete_length(&mut file)?;
    file.set_len(complete)?;
    // A new file is found after a crash only once its folder is on disk. Done at every opening,
    // for a file that was created and not synced before.
    #[cfg(unix)]
    std::fs::File::open(folder(path))?.sync_all()?;
    Ok(file)
}

/// The folder a file is in.
///
/// # Arguments
///
/// * `path` - the file; a bare name is in the working directory.
fn folder(path: &Path) -> &Path {
    path.parent()
        .filter(|folder| !folder.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Where the last complete line ends, which is the whole file unless a crash interrupted a
/// write. Only ever gives up what looks like a result, never the end of some other file.
///
/// # Arguments
///
/// * `file` - open for reading.
fn complete_length(file: &mut std::fs::File) -> std::io::Result<u64> {
    let length = file.seek(SeekFrom::End(0))?;
    let mut end = length;
    let mut chunk = [0; 4096];
    let complete = loop {
        let size = end.min(chunk.len() as u64);
        if size == 0 {
            break 0;
        }
        end -= size;
        file.seek(SeekFrom::Start(end))?;
        let read = &mut chunk[..usize::try_from(size).unwrap_or_default()];
        file.read_exact(read)?;
        if let Some(newline) = read.iter().rposition(|byte| *byte == b'\n') {
            break end + newline as u64 + 1;
        }
    };
    if complete < length {
        let mut first = [0];
        file.seek(SeekFrom::Start(complete))?;
        file.read_exact(&mut first)?;
        if first != *b"{" {
            return Err(std::io::Error::other(
                "it does not end with a newline and is not a results file",
            ));
        }
    }
    Ok(complete)
}

impl Output for FileOutput {
    fn writes(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn writes_to(&self) -> Option<String> {
        // A file that does not exist yet is nobody's input.
        let path = self.path.canonicalize().ok()?;
        Some(path.display().to_string())
    }

    fn memory_bound(&self) -> Option<usize> {
        // The lines are the one copy of the results that the engine counts for every output.
        Some(0)
    }

    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let mut lines = Vec::new();
            for result in results {
                serde_json::to_writer(&mut lines, result)
                    .map_err(|e| Error::Permanent(format!("cannot write a result: {e}")))?;
                lines.push(b'\n');
            }
            self.append(&lines).await.map_err(|e| {
                Error::Transient(format!("cannot write '{}': {e}", self.path.display()))
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use dqstream_sdk::Output as _;

    use super::{FileOutput, FileOutputConfig};
    use crate::test_dir::TestDir;

    #[tokio::test]
    async fn removes_only_an_unfinished_result() {
        let directory = TestDir::new("file-output");
        let path = directory.path("results.ndjson");
        let long = format!("{{}}\n{{\"message\":\"{}", "x".repeat(9000));
        let cases = [
            ("", Some("")),
            ("{}\n{}\n", Some("{}\n{}\n")),
            ("{}\n{\"sche", Some("{}\n")),
            ("{\"sche", Some("")),
            (long.as_str(), Some("{}\n")),
            ("notes\nmore", None),
        ];
        for (content, repaired) in cases {
            fs::write(&path, content).expect("written");

            let outcome = FileOutput::new(FileOutputConfig { path: path.clone() });

            assert_eq!(fs::read_to_string(&path).expect("readable"), content);
            assert_eq!(outcome.is_ok(), repaired.is_some(), "{content:.20}");
            if let (Ok(mut output), Some(repaired)) = (outcome, repaired) {
                output.publish(&[]).await.expect("published");
                assert_eq!(fs::read_to_string(&path).expect("readable"), repaired);
            }
        }
    }

    #[test]
    fn creates_nothing_before_the_first_publish() {
        let directory = TestDir::new("file-output-untouched");
        let path = directory.path("results.ndjson");

        let built = FileOutput::new(FileOutputConfig { path: path.clone() });
        let missing = FileOutput::new(FileOutputConfig {
            path: directory.path("no/such/results.ndjson"),
        });

        assert!(built.is_ok() && missing.is_err());
        assert!(!path.exists());
    }
}
