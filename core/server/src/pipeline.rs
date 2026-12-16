// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The per-pipeline loop: read, check, publish, then commit.

use std::{collections::BTreeMap, time::Duration};

use dqstream_processor::{ClosedWindow, Processor};
use dqstream_sdk::{Error, Output, Source};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Most records taken from the source before results are published.
const MAX_BATCH: usize = 10_000;

/// Waits between attempts to publish: doubling from the first to the second.
const RETRY: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(30));

pub struct PipelineRunner {
    name: String,
    source: Box<dyn Source>,
    output: Box<dyn Output>,
    processor: Processor,
    cancel_token: CancellationToken,
}

impl std::fmt::Debug for PipelineRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineRunner")
            .field("pipeline", &self.name)
            .finish_non_exhaustive()
    }
}

impl PipelineRunner {
    #[must_use]
    pub fn new(
        name: String,
        source: Box<dyn Source>,
        output: Box<dyn Output>,
        processor: Processor,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            name,
            source,
            output,
            processor,
            cancel_token,
        }
    }

    /// Runs until cancelled.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the pipeline. Nothing is committed past the last window
    /// whose results were published.
    pub async fn run(&mut self) -> Result<(), Error> {
        info!(pipeline = %self.name, "Pipeline started");
        let outcome = self.consume().await;
        if let Err(e) = &outcome {
            error!(pipeline = %self.name, error = %e, "Pipeline stopping");
        }
        let open = self.processor.open_records();
        if open > 0 {
            info!(pipeline = %self.name, records = open, "Unfinished windows will be read again");
        }
        info!(pipeline = %self.name, "Pipeline stopped");
        outcome
    }

    async fn consume(&mut self) -> Result<(), Error> {
        loop {
            tokio::select! {
                biased;

                () = self.cancel_token.cancelled() => break,

                polled = self.source.poll(MAX_BATCH, &mut self.processor) => match polled {
                    Ok(0) => debug!(pipeline = %self.name, "Source idle, polling again"),
                    Ok(_) => {}
                    Err(Error::Transient(e)) => {
                        warn!(pipeline = %self.name, error = %e, "Source error, polling again");
                        tokio::time::sleep(RETRY.0).await;
                    }
                    Err(e) => return Err(e),
                }
            }
            if let Some(failure) = self.processor.take_failure() {
                return Err(failure);
            }
            self.deliver().await?;
        }
        // A window may have been completed by the poll that was interrupted.
        self.deliver().await
    }

    /// Publishes the completed windows and only then commits their positions.
    async fn deliver(&mut self) -> Result<(), Error> {
        let windows = self.processor.take_closed();
        if windows.is_empty() {
            return Ok(());
        }
        let mut positions = BTreeMap::new();
        let mut results = Vec::new();
        for ClosedWindow {
            lane,
            last_position,
            record_count,
            results: window_results,
        } in windows
        {
            info!(
                pipeline = %self.name,
                lane,
                records = record_count,
                last_position = %last_position,
                results = window_results.len(),
                "Window complete"
            );
            positions.insert(lane, last_position);
            results.extend(window_results);
        }

        if !results.is_empty() && !self.publish(&results).await? {
            return Ok(());
        }
        for (lane, position) in positions {
            match self.source.commit(lane, position).await {
                Ok(()) => {}
                // The next commit covers this one; at worst the window is read again.
                Err(Error::Transient(e)) => {
                    warn!(pipeline = %self.name, lane, error = %e, "Commit failed");
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Tries until the results are stored. Returns `false` if cancelled first.
    async fn publish(&mut self, results: &[dqstream_sdk::CheckResult]) -> Result<bool, Error> {
        let mut wait = RETRY.0;
        loop {
            match self.output.publish(results).await {
                Ok(()) => return Ok(true),
                Err(Error::Transient(e)) => {
                    warn!(pipeline = %self.name, error = %e, "Publish failed, trying again");
                }
                Err(e) => return Err(e),
            }
            tokio::select! {
                () = self.cancel_token.cancelled() => return Ok(false),
                () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY.1),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use dqstream_processor::{Processor, TargetSpec};
    use dqstream_sdk::{BoxFuture, CheckResult, Error, Output, Record, RecordHandler, Source};
    use tokio_util::sync::CancellationToken;

    use super::PipelineRunner;

    /// What the source and the output were asked to do, in order.
    type Calls = Arc<Mutex<Vec<String>>>;

    fn note(calls: &Calls, call: impl Into<String>) {
        calls.lock().expect("no poisoned lock").push(call.into());
    }

    struct Records {
        left: u128,
        calls: Calls,
        stop: CancellationToken,
    }

    impl Source for Records {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _max: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                if self.left == 0 {
                    self.stop.cancel();
                    return Ok(0);
                }
                self.left -= 1;
                handler.record(Record {
                    lane: 3,
                    position: 9 - self.left,
                    timestamp_ms: None,
                    payload: b"{}",
                });
                Ok(1)
            })
        }

        fn commit(&mut self, lane: u32, position: u128) -> BoxFuture<'_, Result<(), Error>> {
            note(&self.calls, format!("commit {lane} {position}"));
            Box::pin(async { Ok(()) })
        }
    }

    /// Answers each publish with the next of the given errors, then succeeds.
    struct Flaky {
        errors: Vec<Error>,
        calls: Calls,
    }

    impl Output for Flaky {
        fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            let outcome = match self.errors.pop() {
                Some(error) => Err(error),
                None => Ok(()),
            };
            note(
                &self.calls,
                if outcome.is_ok() {
                    "published"
                } else {
                    "failed"
                },
            );
            Box::pin(async { outcome })
        }
    }

    /// Runs two records through a window of two, with a check so that there is a result.
    async fn run(errors: Vec<Error>) -> (Result<(), Error>, Vec<String>) {
        let calls = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![crate::pipeline::tests::counting::spec()],
        }];
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Records {
                left: 2,
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            Box::new(Flaky {
                errors,
                calls: Arc::clone(&calls),
            }),
            Processor::new("p", "s", 2, targets).expect("a valid configuration"),
            stop,
        );
        let outcome = runner.run().await;
        let calls = calls.lock().expect("no poisoned lock").clone();
        (outcome, calls)
    }

    mod counting {
        use dqstream_processor::CheckSpec;
        use dqstream_sdk::{Check, Outcome, Severity, Status, Value};

        struct Nothing;

        impl Check for Nothing {
            fn observe(&mut self, _: Value<'_>) {}

            fn finish(&mut self) -> Outcome {
                Outcome {
                    status: Status::Passed,
                    severity: Severity::Info,
                    observed: None,
                    threshold: None,
                    message: String::new(),
                    details: serde_json::Map::new(),
                }
            }
        }

        pub(super) fn spec() -> CheckSpec {
            CheckSpec {
                name: "nothing".into(),
                kind: "nothing".into(),
                build: Box::new(|| Ok(Box::new(Nothing))),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn commits_only_after_the_results_are_published() {
        let errors = vec![
            Error::Transient("down".into()),
            Error::Transient("down".into()),
        ];
        let (outcome, calls) = run(errors).await;
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(calls, ["failed", "failed", "published", "commit 3 9"]);
    }

    #[tokio::test]
    async fn commits_nothing_when_publishing_cannot_work() {
        let (outcome, calls) = run(vec![Error::Permanent("not allowed".into())]).await;
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(calls, ["failed"]);
    }
}
