// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Appends results to a file, one JSON object per line.

use std::path::PathBuf;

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

#[derive(Debug)]
pub struct FileOutput {
    path: PathBuf,
    file: fs::File,
}

impl FileOutput {
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the file cannot be opened for appending.
    pub fn new(config: FileOutputConfig) -> Result<Self, Error> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&config.path)
            .map_err(|e| Error::Config(format!("cannot open '{}': {e}", config.path.display())))?;
        Ok(Self {
            path: config.path,
            file: fs::File::from_std(file),
        })
    }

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
