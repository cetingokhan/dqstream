// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What a pipeline keeps across restarts, and where.

use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Write as _},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use dqstream_processor::AlertCounter;
use dqstream_sdk::{BoxFuture, Error};
use serde::{Deserialize, Serialize};

/// Version of the format of a [`FileStateStore`].
const VERSION: u32 = 1;

/// Everything a pipeline has to remember after a restart. More may be added to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Snapshot {
    /// Name of the pipeline that saved it.
    pub pipeline: String,
    /// The stream it was reading; positions mean nothing for another one.
    pub stream: String,
    /// Failing windows in a row.
    pub alerts: Vec<AlertCounter>,
}

impl Snapshot {
    /// The state of a pipeline.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - name of the pipeline.
    /// * `stream` - the stream it is reading.
    /// * `alerts` - its failing windows in a row.
    #[must_use]
    pub fn new(
        pipeline: impl Into<String>,
        stream: impl Into<String>,
        alerts: Vec<AlertCounter>,
    ) -> Self {
        Self {
            pipeline: pipeline.into(),
            stream: stream.into(),
            alerts,
        }
    }
}

/// Keeps the state of one pipeline. Only one instance of DQStream uses it at a time.
pub trait StateStore: Send {
    /// Where the state is, for messages, such as `state file 'orders.json'`.
    fn location(&self) -> String;

    /// What was saved last, or `None` if nothing ever was. Called once, when the pipeline
    /// starts, so a state that could not be saved either should fail here.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if there is a state that cannot be read, since starting from
    /// nothing instead would silently forget it, or if no state can be written.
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

/// The state of a pipeline as its workers share it: one of them saves it at a time, for all.
pub(crate) struct State {
    /// How often a worker asked for a save.
    asked: AtomicU64,
    /// A save failed until the pipeline was stopped. Stopping waits for that one, not for one more
    /// of each worker.
    gave_up: AtomicBool,
    /// Where the state goes, and how many of those who asked have their counts in there.
    store: tokio::sync::Mutex<(Box<dyn StateStore>, u64)>,
}

/// The right to save the state, which nobody else has meanwhile.
pub(crate) struct Turn<'a> {
    /// As in [`State`].
    store: tokio::sync::MutexGuard<'a, (Box<dyn StateStore>, u64)>,
    /// Who asked before this, and so is served by this save.
    serves: u64,
}

impl State {
    /// A state that was loaded already.
    ///
    /// # Arguments
    ///
    /// * `store` - where it goes.
    pub(crate) fn new(store: Box<dyn StateStore>) -> Self {
        Self {
            asked: AtomicU64::new(0),
            gave_up: AtomicBool::new(false),
            store: tokio::sync::Mutex::new((store, 0)),
        }
    }

    /// Waits until nobody else saves. Returns `None` if what the caller had counted before the
    /// call was saved meanwhile. Else the caller takes its snapshot after this, so that it has the
    /// counts of everyone who waits by then.
    pub(crate) async fn turn(&self) -> Option<Turn<'_>> {
        let own = self.asked.fetch_add(1, Ordering::AcqRel) + 1;
        let store = self.store.lock().await;
        (store.1 < own).then(|| Turn {
            store,
            serves: self.asked.load(Ordering::Acquire),
        })
    }

    /// Whether nothing is saved any more.
    pub(crate) fn gave_up(&self) -> bool {
        self.gave_up.load(Ordering::Acquire)
    }

    /// Notes that nothing will be saved any more.
    pub(crate) fn give_up(&self) {
        self.gave_up.store(true, Ordering::Release);
    }
}

impl Turn<'_> {
    /// Where to save the state.
    pub(crate) fn store(&mut self) -> &mut dyn StateStore {
        self.store.0.as_mut()
    }

    /// Notes that the state was saved.
    pub(crate) fn done(mut self) {
        self.store.1 = self.serves;
    }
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
    /// Held while the file is replaced. A save that is given up on goes on in its thread, and the
    /// next one writes to the same temporary file.
    writing: Arc<Mutex<()>>,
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
        Ok(Self {
            path,
            writing: Arc::default(),
        })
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

    /// Creates and removes the temporary file, so that a place that cannot be written to stops
    /// the pipeline before it reads anything.
    fn probe(&self) -> Result<(), Error> {
        let temporary = temporary(&self.path);
        create_fresh(&temporary)
            .and_then(|_| fs::remove_file(&temporary))
            .map_err(|e| {
                Error::Permanent(format!(
                    "cannot write state file '{}': {e}",
                    self.path.display()
                ))
            })
    }
}

impl StateStore for FileStateStore {
    fn location(&self) -> String {
        format!("state file '{}'", self.path.display())
    }

    fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
        // Read once, before the pipeline does anything else.
        Box::pin(async {
            let saved = self.read()?;
            self.probe()?;
            Ok(saved)
        })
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
            let writing = Arc::clone(&self.writing);
            let replacing = move || {
                let _alone = writing.lock().unwrap_or_else(PoisonError::into_inner);
                replace(&path, &bytes)
            };
            tokio::task::spawn_blocking(replacing)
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

/// Where the new content of a file is written before it replaces the file.
///
/// # Arguments
///
/// * `path` - the file.
pub(crate) fn temporary(path: &Path) -> OsString {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    temporary
}

/// A new, empty file at `path`. What is there is removed, not written to, so that a link left
/// at that place is not followed.
///
/// # Arguments
///
/// * `path` - the file to create; a folder there is an error.
fn create_fresh(path: &OsString) -> io::Result<File> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    OpenOptions::new().write(true).create_new(true).open(path)
}

/// Replaces the content of a file in one step that survives a crash.
///
/// # Arguments
///
/// * `path` - the file to replace.
/// * `bytes` - its new content.
fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = temporary(path);
    let mut file = create_fresh(&temporary)?;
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

    use super::{FileStateStore, Snapshot, State, StateStore};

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

    #[tokio::test]
    async fn one_save_serves_all_who_waited_for_it() {
        let folder = Folder::new("turns");
        let state = State::new(Box::new(folder.store()));
        let first = state.turn().await.expect("nobody else saves");
        // Both wait for the first one, whose snapshot may not have their counts.
        tokio::join!(
            async { state.turn().await.expect("not served yet").done() },
            async { assert!(state.turn().await.is_none(), "served by the second") },
            async { first.done() },
        );

        // One that could not save serves nobody.
        drop(state.turn().await.expect("a turn"));
        assert!(state.turn().await.is_some());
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

        // A save that cannot write at all. The load has removed what was left behind.
        fs::create_dir(&temporary).expect("in the way");
        let outcome = folder.store().save(&snapshot(2)).await;
        assert!(matches!(outcome, Err(Error::Transient(_))), "{outcome:?}");

        // Nor could a new pipeline, which says so before it reads anything.
        let error = folder.store().load().await.expect_err("cannot write");
        assert!(
            matches!(&error, Error::Permanent(e) if e.contains("cannot write state file")),
            "{error}"
        );

        fs::remove_dir(&temporary).expect("removed");
        assert_eq!(
            folder.store().load().await.expect("readable"),
            Some(snapshot(1))
        );
        assert!(!temporary.exists(), "the probe leaves nothing behind");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn does_not_write_through_a_link_left_at_the_temporary_path() {
        let folder = Folder::new("link");
        let other = folder.0.join("other");
        fs::write(&other, "untouched").expect("written");

        for _ in ["a save", "the probe of a load"] {
            std::os::unix::fs::symlink(&other, folder.0.join("state.json.tmp")).expect("linked");
            folder.store().save(&snapshot(1)).await.expect("saved");
            std::os::unix::fs::symlink(&other, folder.0.join("state.json.tmp")).expect("linked");
            folder.store().load().await.expect("readable");
            assert_eq!(fs::read_to_string(&other).expect("readable"), "untouched");
        }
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
