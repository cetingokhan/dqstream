// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What each pipeline is doing, served over HTTP for probes: `/livez` answers while the process
//! does, `/readyz` only while every pipeline is running.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use serde::Serialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

/// Most requests answered at the same time.
const CONNECTIONS: usize = 16;

/// Most bytes read of a request; only its first line matters.
const REQUEST: usize = 1024;

/// How long a client may take to send its request and take the answer.
const PATIENCE: Duration = Duration::from_secs(5);

/// What a pipeline is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Reading and publishing.
    Running,
    /// Waiting to try again after an error that may pass.
    Retrying,
    /// Ended, or never started.
    Stopped,
}

/// The state of every pipeline; clones share it.
#[derive(Debug, Clone, Default)]
pub struct Health {
    /// By the name of the pipeline.
    pipelines: Arc<Mutex<BTreeMap<String, State>>>,
}

/// What `/readyz` answers with.
#[derive(Serialize)]
struct Report<'a> {
    /// The pipelines by name.
    pipelines: &'a BTreeMap<String, State>,
}

impl Health {
    /// Adds a pipeline, as running until the reporter says otherwise.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - its name.
    #[must_use]
    pub fn reporter(&self, pipeline: &str) -> Reporter {
        Reporter::joining(Arc::new(Shared {
            health: self.clone(),
            pipeline: pipeline.to_string(),
            parts: Mutex::default(),
        }))
    }

    /// Records the state of a pipeline.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - its name.
    /// * `state` - what it is doing now.
    fn set(&self, pipeline: &str, state: State) {
        self.pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(pipeline.to_string(), state);
    }

    /// What a pipeline was last reported as, if it was added.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - its name.
    #[cfg(test)]
    pub(crate) fn state(&self, pipeline: &str) -> Option<State> {
        self.pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(pipeline)
            .copied()
    }

    /// A copy of the state of every pipeline, in the order of their names.
    pub(crate) fn states(&self) -> Vec<(String, State)> {
        self.pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(pipeline, state)| (pipeline.clone(), *state))
            .collect()
    }

    /// The status line and body that answer a request.
    ///
    /// # Arguments
    ///
    /// * `path` - what was asked for, without a query.
    fn answer(&self, path: &str) -> (&'static str, String) {
        match path {
            "/livez" => ("200 OK", "ok\n".to_string()),
            "/readyz" => {
                let pipelines = self
                    .pipelines
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let ready = !pipelines.is_empty()
                    && pipelines.values().all(|state| *state == State::Running);
                let status = if ready {
                    "200 OK"
                } else {
                    "503 Service Unavailable"
                };
                let body = serde_json::to_string(&Report {
                    pipelines: &pipelines,
                })
                .unwrap_or_default();
                (status, body)
            }
            _ => ("404 Not Found", "not found\n".to_string()),
        }
    }

    /// Answers requests until the task is dropped.
    ///
    /// # Arguments
    ///
    /// * `listener` - bound to the address the probes call.
    pub(crate) async fn serve(self, listener: TcpListener) {
        let free = Arc::new(Semaphore::new(CONNECTIONS));
        loop {
            let Ok(permit) = Arc::clone(&free).acquire_owned().await else {
                return;
            };
            match listener.accept().await {
                Ok((stream, _)) => {
                    let health = self.clone();
                    tokio::spawn(async move {
                        // A client that goes away or is too slow gets no answer.
                        let _ = tokio::time::timeout(PATIENCE, health.respond(stream)).await;
                        drop(permit);
                    });
                }
                // For example too many open files; do not spin.
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// Reads one request and answers it.
    ///
    /// # Arguments
    ///
    /// * `stream` - a new connection; closed afterwards.
    async fn respond(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let mut request = [0; REQUEST];
        let mut length = 0;
        while length < REQUEST && !request[..length].contains(&b'\n') {
            let read = stream.read(&mut request[length..]).await?;
            if read == 0 {
                break;
            }
            length += read;
        }
        let line = String::from_utf8_lossy(&request[..length]);
        let target = line.split_whitespace().nth(1).unwrap_or_default();
        let path = target.split('?').next().unwrap_or_default();

        let (status, body) = self.answer(path);
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await
    }
}

/// What the reporters of one pipeline have in common.
#[derive(Debug)]
struct Shared {
    /// Where the state is recorded.
    health: Health,
    /// Name of the pipeline.
    pipeline: String,
    /// The parts of the pipeline that still work.
    parts: Mutex<Parts>,
}

/// How many parts of a pipeline work, and how many of those wait to try again.
#[derive(Debug, Default)]
struct Parts {
    /// Those with a reporter.
    working: usize,
    /// Those whose reporter said that something fails.
    failing: usize,
}

impl Shared {
    /// Changes the counts and records the state that follows from them.
    ///
    /// # Arguments
    ///
    /// * `change` - what happened to a part.
    fn update(&self, change: impl FnOnce(&mut Parts)) {
        // Held until the state is recorded: two parts must not record theirs in the wrong order.
        let mut parts = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        change(&mut parts);
        let state = match *parts {
            Parts { working: 0, .. } => State::Stopped,
            Parts { failing: 0, .. } => State::Running,
            Parts { .. } => State::Retrying,
        };
        self.health.set(&self.pipeline, state);
    }
}

/// How one part of a pipeline reports what it is doing. The pipeline retries while any part does,
/// and has stopped when the reporters of all parts are dropped.
#[derive(Debug)]
pub struct Reporter {
    /// Shared by the parts of the pipeline.
    shared: Arc<Shared>,
    /// The last read failed.
    reading_fails: bool,
    /// The last publish failed.
    publishing_fails: bool,
    /// The last commits of positions failed.
    committing_fails: bool,
}

impl Reporter {
    /// The reporter of a new part, which works.
    ///
    /// # Arguments
    ///
    /// * `shared` - of the pipeline it is a part of.
    fn joining(shared: Arc<Shared>) -> Self {
        shared.update(|parts| parts.working += 1);
        Self {
            shared,
            reading_fails: false,
            publishing_fails: false,
            committing_fails: false,
        }
    }

    /// A reporter for another part of the same pipeline.
    pub(crate) fn part(&self) -> Self {
        Self::joining(Arc::clone(&self.shared))
    }

    /// Whether this part waits to try something again.
    fn fails(&self) -> bool {
        self.reading_fails || self.publishing_fails || self.committing_fails
    }

    /// Says whether reading from the source is failing.
    ///
    /// # Arguments
    ///
    /// * `fails` - `true` after an error that may pass.
    pub(crate) fn reading(&mut self, fails: bool) {
        let before = self.fails();
        self.reading_fails = fails;
        self.record(before);
    }

    /// Says whether publishing the results is failing.
    ///
    /// # Arguments
    ///
    /// * `fails` - `true` after an error that may pass.
    pub(crate) fn publishing(&mut self, fails: bool) {
        let before = self.fails();
        self.publishing_fails = fails;
        self.record(before);
    }

    /// Says whether committing the positions is failing.
    ///
    /// # Arguments
    ///
    /// * `fails` - `true` after several errors in a row that may pass.
    pub(crate) fn committing(&mut self, fails: bool) {
        let before = self.fails();
        self.committing_fails = fails;
        self.record(before);
    }

    /// Records a change of whether this part fails.
    ///
    /// # Arguments
    ///
    /// * `before` - whether it failed before the last report.
    fn record(&self, before: bool) {
        match (before, self.fails()) {
            (false, true) => self.shared.update(|parts| parts.failing += 1),
            (true, false) => self.shared.update(|parts| parts.failing -= 1),
            _ => {}
        }
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        let failing = usize::from(self.fails());
        self.shared.update(|parts| {
            parts.working -= 1;
            parts.failing -= failing;
        });
    }
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::{Health, State};

    #[test]
    fn is_ready_only_while_every_pipeline_runs() {
        let health = Health::default();
        let status = || health.answer("/readyz").0;
        assert!(status().starts_with("503"), "no pipeline at all");

        let mut first = health.reporter("first");
        let second = health.reporter("second");
        assert!(status().starts_with("200"));

        first.publishing(true);
        assert!(status().starts_with("503"));
        first.reading(true);
        first.publishing(false);
        assert!(status().starts_with("503"), "reading still fails");
        first.reading(false);
        assert!(status().starts_with("200"));

        first.committing(true);
        assert!(status().starts_with("503"));
        first.committing(false);
        assert!(status().starts_with("200"));

        drop(second);
        let (status, body) = health.answer("/readyz");
        assert!(status.starts_with("503"));
        assert_eq!(
            body,
            r#"{"pipelines":{"first":"running","second":"stopped"}}"#
        );
    }

    #[test]
    fn a_pipeline_retries_while_any_part_does_and_stops_with_the_last() {
        let health = Health::default();
        let mut first = health.reporter("p");
        let mut second = first.part();

        first.reading(true);
        second.publishing(true);
        first.reading(false);
        assert_eq!(health.state("p"), Some(State::Retrying), "the second fails");
        drop(second);
        assert_eq!(health.state("p"), Some(State::Running));
        first.committing(true);
        drop(first);
        assert_eq!(health.state("p"), Some(State::Stopped));
    }

    #[tokio::test]
    async fn answers_over_http() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        tokio::spawn(Health::default().serve(listener));

        for (path, expected) in [
            ("/livez", "HTTP/1.1 200 OK"),
            ("/readyz?verbose", "HTTP/1.1 503"),
            ("/", "HTTP/1.1 404"),
        ] {
            let mut stream = TcpStream::connect(address).await.expect("a connection");
            let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
            stream.write_all(request.as_bytes()).await.expect("sent");
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.expect("an answer");
            assert!(answer.starts_with(expected), "{path}: {answer}");
        }
    }
}
