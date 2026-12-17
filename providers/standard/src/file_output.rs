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
    /// The results file, for messages.
    path: PathBuf,
    /// Open for appending.
    file: fs::File,
}

impl FileOutput {
    /// Opens the results file.
    ///
    /// # Arguments
    ///
    /// * `config` - the file to append to.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the file cannot be opened for appending.
    pub fn new(config: FileOutputConfig) -> Result<Self, Error> {
        let file = open(&config.path)
            .map_err(|e| Error::Config(format!("cannot open '{}': {e}", config.path.display())))?;
        Ok(Self {
            path: config.path,
            file: fs::File::from_std(file),
        })
    }

    /// Appends the lines and waits until they are on disk; on failure the file is cut back.
    ///
    /// # Arguments
    ///
    /// * `lines` - complete lines, each ending with a newline.
    async fn append(&mut self, lines: &[u8]) -> std::io::Result<()> {
        let before = self.file.metadata().await?.len();
        let written = async {
            self.file.write_all(lines).await?;
            self.file.flush().await?;
            // Positions are committed next, so the results must survive a crash.
            self.file.sync_data().await
        }
        .await;
        if written.is_err() {
            // Do not leave half a line for the next attempt to continue.
            let _ = self.file.set_len(before).await;
        }
        written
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
        // Only ever cut what looks like a result, never the end of some other file.
        let mut first = [0];
        file.seek(SeekFrom::Start(complete))?;
        file.read_exact(&mut first)?;
        if first != *b"{" {
            return Err(std::io::Error::other(
                "it does not end with a newline and is not a results file",
            ));
        }
        file.set_len(complete)?;
    }
    Ok(file)
}

impl Output for FileOutput {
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

    use super::{FileOutput, FileOutputConfig};
    use crate::test_dir::TestDir;

    #[test]
    fn removes_only_an_unfinished_result() {
        let directory = TestDir::new("file-output");
        let path = directory.path("results.ndjson");
        let open = |content: &str| {
            fs::write(&path, content).expect("written");
            let outcome = FileOutput::new(FileOutputConfig { path: path.clone() });
            (
                outcome.is_ok(),
                fs::read_to_string(&path).expect("readable"),
            )
        };
        let long = format!("{{}}\n{{\"message\":\"{}", "x".repeat(9000));

        assert_eq!(open(""), (true, String::new()));
        assert_eq!(open("{}\n{}\n"), (true, "{}\n{}\n".into()));
        assert_eq!(open("{}\n{\"sche"), (true, "{}\n".into()));
        assert_eq!(open("{\"sche"), (true, String::new()));
        assert_eq!(open(&long), (true, "{}\n".into()));
        assert_eq!(open("notes\nmore"), (false, "notes\nmore".into()));
    }
}
