// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What a pipeline keeps across restarts, and where.

use std::{
    fs::{self, File},
    io::{self, Write as _},
    path::{Path, PathBuf},
};

use dqstream_processor::AlertCounter;
use dqstream_sdk::{BoxFuture, Error};
use serde::{Deserialize, Serialize};

/// Version of the format of a [`FileStateStore`].
const VERSION: u32 = 1;

/// Everything a pipeline has to remember after a restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    /// Name of the pipeline that saved it.
    pub pipeline: String,
    /// The stream it was reading; positions mean nothing for another one.
    pub stream: String,
    /// Failing windows in a row.
    pub alerts: Vec<AlertCounter>,
}

/// Keeps the state of one pipeline. Only one instance of DQStream uses it at a time.
pub trait StateStore: Send {
    /// What was saved last, or `None` if nothing ever was.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if there is a state that cannot be read; starting from nothing
    /// instead would silently forget it.
    fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>>;

    /// Replaces the saved state as a whole. After a failure or a crash, [`StateStore::load`]
    /// gives either the old state or the new one, never a mixture.
    ///
    /// # Arguments
    ///
    /// * `snapshot` - the whole state.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] if trying again may help, [`Error::Permanent`] if not.
    fn save<'a>(&'a mut self, snapshot: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>>;
}

/// What the file holds: the snapshot and the version of the format.
#[derive(Serialize, Deserialize)]
struct Stored<S> {
    /// [`VERSION`].
    version: u32,
    /// The state.
    state: S,
}

/// Only the version of a file, which is read first so that another format is named as such.
#[derive(Deserialize)]
struct Version {
    /// The format of the file.
    version: u32,
}

/// Keeps the state in one JSON file, replaced in one step.
///
/// A save writes `<path>.tmp`, waits until it is on disk and renames it over the file.
#[derive(Debug)]
pub struct FileStateStore {
    /// The state file.
    path: PathBuf,
}

impl FileStateStore {
    /// Looks at the place of the file without creating or changing anything.
    ///
    /// # Arguments
    ///
    /// * `path` - the state file; it need not exist, its folder has to.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the folder does not exist or the path is a folder.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, Error> {
        let path = path.into();
        let refuse =
            |reason: &str| Error::Config(format!("state_file '{}': {reason}", path.display()));
        if path.is_dir() || path.file_name().is_none() {
            return Err(refuse("this is not a file"));
        }
        if !folder(&path).is_dir() {
            return Err(refuse("its folder does not exist"));
        }
        Ok(Self { path })
    }

    /// Reads and decodes the file.
    fn read(&self) -> Result<Option<Snapshot>, Error> {
        let path = self.path.display();
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(Error::Permanent(format!(
                    "cannot read state file '{path}': {e}"
                )));
            }
        };
        let corrupt = |e: serde_json::Error| {
            Error::Permanent(format!(
                "state file '{path}' is corrupt: {e}. Restore it, or move it away to count \
                 from zero"
            ))
        };
        let Version { version } = serde_json::from_slice(&bytes).map_err(corrupt)?;
        if version != VERSION {
            return Err(Error::Permanent(format!(
                "state file '{path}' has format version {version}; this build reads version \
                 {VERSION}"
            )));
        }
        let stored: Stored<Snapshot> = serde_json::from_slice(&bytes).map_err(corrupt)?;
        Ok(Some(stored.state))
    }
}

impl StateStore for FileStateStore {
    fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
        // Read once, before the pipeline does anything else.
        Box::pin(async { self.read() })
    }

    fn save<'a>(&'a mut self, snapshot: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let bytes = serde_json::to_vec(&Stored {
                version: VERSION,
                state: snapshot,
            })
            .map_err(|e| Error::Permanent(format!("cannot encode the state: {e}")))?;
            let path = self.path.clone();
            // Waits for the disk, so not on a thread that other pipelines run on.
            tokio::task::spawn_blocking(move || replace(&path, &bytes))
                .await
                .map_err(|e| Error::Permanent(format!("the save task failed: {e}")))?
                .map_err(|e| {
                    Error::Transient(format!(
                        "cannot write state file '{}': {e}",
                        self.path.display()
                    ))
                })
        })
    }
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

/// Replaces the content of a file in one step that survives a crash.
///
/// # Arguments
///
/// * `path` - the file to replace.
/// * `bytes` - its new content.
fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let mut file = File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)?;
    // The rename is on disk only once the folder is.
    #[cfg(unix)]
    File::open(folder(path))?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use dqstream_processor::AlertCounter;
    use dqstream_sdk::Error;

    use super::{FileStateStore, Snapshot, StateStore};

    /// An empty folder of its own, removed when dropped.
    struct Folder(PathBuf);

    impl Folder {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("dqstream-state-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("a temporary folder");
            Self(path)
        }

        fn store(&self) -> FileStateStore {
            FileStateStore::new(self.0.join("state.json")).expect("a store")
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn snapshot(failures: u32) -> Snapshot {
        Snapshot {
            pipeline: "p".into(),
            stream: "s".into(),
            alerts: vec![AlertCounter {
                lane: 2,
                target: "amount".into(),
                check: "null_ratio".into(),
                // Positions are wider than the numbers of JSON parsers in other languages.
                windows: vec![(u128::MAX, failures)],
            }],
        }
    }

    #[tokio::test]
    async fn gives_back_what_was_saved_last() {
        let folder = Folder::new("round-trip");

        assert_eq!(folder.store().load().await.expect("readable"), None);
        assert!(!folder.0.join("state.json").exists());
        for failures in [1, 2] {
            folder
                .store()
                .save(&snapshot(failures))
                .await
                .expect("saved");
        }
        assert_eq!(
            folder.store().load().await.expect("readable"),
            Some(snapshot(2))
        );
    }

    #[tokio::test]
    async fn an_interrupted_or_failed_save_leaves_the_previous_state() {
        let folder = Folder::new("interrupted");
        folder.store().save(&snapshot(1)).await.expect("saved");

        // What a crash in the middle of a write leaves behind.
        let temporary = folder.0.join("state.json.tmp");
        fs::write(&temporary, r#"{"version":1,"sta"#).expect("written");
        assert_eq!(
            folder.store().load().await.expect("readable"),
            Some(snapshot(1))
        );

        // A save that cannot write at all.
        fs::remove_file(&temporary).expect("removed");
        fs::create_dir(&temporary).expect("in the way");
        let outcome = folder.store().save(&snapshot(2)).await;
        assert!(matches!(outcome, Err(Error::Transient(_))), "{outcome:?}");
        assert_eq!(
            folder.store().load().await.expect("readable"),
            Some(snapshot(1))
        );
    }

    #[tokio::test]
    async fn says_what_is_wrong_with_a_state_it_cannot_use() {
        let folder = Folder::new("corrupt");
        folder.store().save(&snapshot(1)).await.expect("saved");
        let path = folder.0.join("state.json");
        let whole = fs::read_to_string(&path).expect("readable");

        for (content, expected) in [
            ("", "is corrupt"),
            (&whole[..whole.len() / 2], "is corrupt"),
            ("\0\0\0\0", "is corrupt"),
            (r#"{"version":1,"state":{}}"#, "is corrupt"),
            (r#"{"version":2,"other":true}"#, "format version 2"),
        ] {
            fs::write(&path, content).expect("written");
            let error = folder.store().load().await.expect_err(content).to_string();
            assert!(
                error.contains("state.json") && error.contains(expected),
                "{content:?}: {error}"
            );
        }
    }

    #[test]
    fn refuses_a_place_no_file_can_be() {
        let folder = Folder::new("place");

        for path in [folder.0.clone(), folder.0.join("no/such/state.json")] {
            let outcome = FileStateStore::new(path);
            assert!(matches!(outcome, Err(Error::Config(_))), "{outcome:?}");
        }
    }
}
