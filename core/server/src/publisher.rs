// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What the workers of a pipeline have in common on the way out: one task gives their results to
//! the sinks.
//!
//! A worker hands over a batch and waits until it is stored. What several workers have waiting is
//! published together, so a slow sink is asked less often rather than by one worker after another,
//! and no sink has to bear being used by several workers at once.

use std::sync::{Arc, Mutex, PoisonError};

use dqstream_sdk::{CheckResult, Error, Output};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::{extras::Extras, health::Reporter, metrics::Meter, pipeline::RETRY};

/// Lanes taken away from a worker while its batch waits: written by the worker, and read before
/// each attempt to publish.
pub(crate) type Revoked = Arc<Mutex<Vec<u32>>>;

/// The results of the windows that one worker completed together. A worker waits for its reply
/// before it sends another, so there is one for each worker at most.
pub(crate) struct Batch {
    /// The number of the worker, which the metrics keep for each lane.
    pub worker: usize,
    /// What to publish.
    pub results: Vec<CheckResult>,
    /// Lanes whose results are not to be published any more. It is kept for each batch, because
    /// the worker that was given such a lane can have results of it in the same attempt.
    pub revoked: Revoked,
    /// Told `true` once the results are stored, and `false` if that was given up on because the
    /// pipeline stops. Dropped without a word if publishing failed for good.
    pub reply: oneshot::Sender<bool>,
}

/// A batch whose results were put together with those of others, in order.
struct Part {
    /// As in [`Batch`].
    worker: usize,
    /// How many of the results are its own.
    count: usize,
    /// As in [`Batch`].
    revoked: Revoked,
    /// As in [`Batch`].
    reply: oneshot::Sender<bool>,
}

/// Gives the results of all workers of a pipeline to its sinks.
pub(crate) struct Publisher {
    /// Name of the pipeline, for logs.
    pub pipeline: String,
    /// The sinks that have to store the results, by the name logs call them.
    pub outputs: Vec<(String, Box<dyn Output>)>,
    /// The optional sinks and notifiers.
    pub extras: Extras,
    /// Cancelled when the pipeline stops, and by the publisher when it fails for good.
    pub cancel_token: CancellationToken,
    /// Told when publishing fails and when it works again.
    pub reporter: Reporter,
    /// Counts what was stored and the attempts that failed, if metrics are served.
    pub meter: Option<Arc<Meter>>,
}

impl Publisher {
    /// Publishes what the workers send until all of them have ended.
    ///
    /// # Arguments
    ///
    /// * `batches` - from the workers.
    ///
    /// # Errors
    ///
    /// Returns the error of a sink that cannot pass. The pipeline is cancelled before the workers
    /// notice, and none of them is told that its results are stored.
    pub(crate) async fn run(mut self, mut batches: mpsc::Receiver<Batch>) -> Result<(), Error> {
        let mut outcome = Ok(());
        // Stopping waits for one failed attempt, not for one more with each batch that waited.
        let mut gave_up = false;
        while let Some(first) = batches.recv().await {
            let mut results = first.results;
            let mut parts = vec![Part {
                worker: first.worker,
                count: results.len(),
                revoked: first.revoked,
                reply: first.reply,
            }];
            while let Ok(next) = batches.try_recv() {
                parts.push(Part {
                    worker: next.worker,
                    count: next.results.len(),
                    revoked: next.revoked,
                    reply: next.reply,
                });
                results.extend(next.results);
            }
            let stored = if gave_up {
                Ok(false)
            } else {
                self.store(&mut results, &mut parts).await
            };
            match stored {
                Ok(stored) => {
                    gave_up = !stored;
                    if stored {
                        // A lane may have been taken away during the last attempt.
                        drop_revoked(&mut results, &mut parts);
                        if let Some(meter) = &self.meter {
                            // Those of each worker on their own: the metrics keep which worker
                            // has a lane.
                            let mut rest = results.as_slice();
                            for part in &parts {
                                let (own, others) = rest.split_at(part.count.min(rest.len()));
                                meter.add(part.worker, own);
                                rest = others;
                            }
                        }
                        self.extras.offer(results);
                    }
                    for part in parts {
                        // A worker that failed meanwhile does not wait any more.
                        let _ = part.reply.send(stored);
                    }
                }
                Err(e) => {
                    // Before the replies are dropped, so that every worker finds itself cancelled.
                    self.cancel_token.cancel();
                    outcome = Err(e);
                    break;
                }
            }
        }
        drop(batches);
        self.extras.finish().await;
        outcome
    }

    /// Publishes the results to every sink, trying again after passing errors, and only those that
    /// have not stored them yet. Returns `false` if cancelled first.
    ///
    /// # Arguments
    ///
    /// * `results` - published together. Those of lanes that were taken away are dropped before
    ///   each attempt, and with nothing left to publish it is done.
    /// * `parts` - whose results they are.
    async fn store(
        &mut self,
        results: &mut Vec<CheckResult>,
        parts: &mut [Part],
    ) -> Result<bool, Error> {
        let pipeline = &self.pipeline;
        let mut wait = RETRY.0;
        let mut stored = vec![false; self.outputs.len()];
        loop {
            drop_revoked(results, parts);
            if results.is_empty() {
                // Nothing is being tried again any more.
                self.reporter.publishing(false);
                return Ok(true);
            }
            let outputs = self.outputs.iter_mut().zip(&mut stored).enumerate();
            for (at, ((name, output), stored)) in outputs {
                if *stored {
                    continue;
                }
                match output.publish(results).await {
                    Ok(()) => *stored = true,
                    Err(Error::Transient(e)) => {
                        if let Some(meter) = &self.meter {
                            meter.failed(at);
                        }
                        warn!(%pipeline, sink = %name, error = %e, "Publish failed, trying again");
                    }
                    Err(e) => return Err(e),
                }
            }
            let failing = stored.iter().any(|stored| !stored);
            self.reporter.publishing(failing);
            if !failing {
                return Ok(true);
            }
            tokio::select! {
                () = self.cancel_token.cancelled() => return Ok(false),
                () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY.1),
            }
        }
    }
}

/// Drops the results of lanes that were taken away from the worker they came from.
///
/// # Arguments
///
/// * `results` - of all parts, in order.
/// * `parts` - whose results they are.
fn drop_revoked(results: &mut Vec<CheckResult>, parts: &mut [Part]) {
    let revoked = |part: &Part| {
        let revoked = part.revoked.lock().unwrap_or_else(PoisonError::into_inner);
        revoked.clone()
    };
    if parts.iter().all(|part| revoked(part).is_empty()) {
        return;
    }
    let mut all = std::mem::take(results).into_iter();
    for part in parts {
        let revoked = revoked(part);
        let before = results.len();
        let own = all.by_ref().take(part.count);
        results.extend(own.filter(|result| !revoked.contains(&result.window.lane)));
        part.count = results.len() - before;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};
    use tokio::sync::{mpsc, oneshot};
    use tokio_util::sync::CancellationToken;

    use super::{Batch, Publisher, Revoked};
    use crate::{extras::Extras, health::Health};

    /// The IDs each publish was given.
    type Published = Arc<Mutex<Vec<Vec<String>>>>;

    /// Fails with the given errors, last first, and then works.
    struct Sink {
        errors: Vec<Error>,
        published: Published,
        /// Loses lane 1 during the first attempt.
        loses: Option<Revoked>,
    }

    impl Output for Sink {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            let ids = results.iter().map(|result| result.id.clone()).collect();
            self.published.lock().expect("no poisoned lock").push(ids);
            if let Some(revoked) = self.loses.take() {
                revoked.lock().expect("no poisoned lock").push(1);
            }
            let outcome = self.errors.pop().map_or(Ok(()), Err);
            Box::pin(async { outcome })
        }
    }

    fn result(id: &str, lane: u32) -> CheckResult {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1, "id": id, "pipeline": "p",
            "window": {
                "stream": "s", "lane": lane, "first_position": "0", "last_position": "9",
                "record_count": 10, "start_time": null, "end_time": null,
                "close_reason": "count"
            },
            "target": "f", "check": { "name": "c", "kind": "k" },
            "status": "passed", "severity": "info", "observed": null, "threshold": null,
            "records": { "evaluated": 10, "malformed": 0 }, "message": "", "details": {}
        }))
        .expect("a result")
    }

    fn publisher(sink: Sink, cancel_token: &CancellationToken) -> Publisher {
        Publisher {
            pipeline: "p".into(),
            outputs: vec![("sinks[0]".into(), Box::new(sink))],
            extras: Extras::start("p", Vec::new(), None),
            cancel_token: cancel_token.clone(),
            reporter: Health::default().reporter("p"),
            meter: None,
        }
    }

    /// Queues the batches, publishes them, and returns the end of the publisher, the reply to
    /// each batch and whether the pipeline was cancelled.
    async fn publish(
        sink: Sink,
        batches: Vec<(Vec<CheckResult>, Revoked)>,
    ) -> (Result<(), Error>, Vec<Option<bool>>, bool) {
        let (sender, receiver) = mpsc::channel(batches.len());
        let mut replies = Vec::new();
        for (results, revoked) in batches {
            let (reply, stored) = oneshot::channel();
            let batch = Batch {
                worker: 0,
                results,
                revoked,
                reply,
            };
            assert!(sender.send(batch).await.is_ok());
            replies.push(stored);
        }
        drop(sender);
        let cancel_token = CancellationToken::new();
        let outcome = publisher(sink, &cancel_token).run(receiver).await;
        let mut told = Vec::new();
        for reply in replies {
            told.push(reply.await.ok());
        }
        (outcome, told, cancel_token.is_cancelled())
    }

    #[tokio::test(start_paused = true)]
    async fn publishes_what_waits_together_without_what_one_worker_lost() {
        let published = Published::default();
        let lost = Revoked::default();
        let sink = Sink {
            errors: vec![Error::Transient("not now".into())],
            published: Arc::clone(&published),
            loses: Some(Arc::clone(&lost)),
        };

        // Lane 1 moves from the first worker to the second while both batches wait.
        let batches = vec![
            (vec![result("old 1", 1), result("old 2", 2)], lost),
            (vec![result("new 1", 1)], Revoked::default()),
        ];
        let (outcome, told, cancelled) = publish(sink, batches).await;

        outcome.expect("published");
        assert_eq!(told, [Some(true), Some(true)]);
        assert!(!cancelled);
        assert_eq!(
            *published.lock().expect("no poisoned lock"),
            [vec!["old 1", "old 2", "new 1"], vec!["old 2", "new 1"]]
        );
    }

    #[tokio::test]
    async fn tells_nobody_that_results_are_stored_when_a_sink_fails_for_good() {
        let sink = Sink {
            errors: vec![Error::Permanent("refused".into())],
            published: Published::default(),
            loses: None,
        };
        let batches = vec![
            (vec![result("a", 1)], Revoked::default()),
            (vec![result("b", 2)], Revoked::default()),
        ];
        let (outcome, told, cancelled) = publish(sink, batches).await;
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(told, [None, None]);
        assert!(cancelled);
    }

    #[tokio::test]
    async fn stopping_waits_for_one_failed_attempt_and_not_for_one_of_each_worker() {
        let published = Published::default();
        let sink = Sink {
            errors: vec![
                Error::Transient("not now".into()),
                Error::Transient("not now".into()),
            ],
            published: Arc::clone(&published),
            loses: None,
        };
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();
        let (sender, receiver) = mpsc::channel(1);
        let workers = async move {
            for id in ["a", "b"] {
                let (reply, stored) = oneshot::channel();
                let batch = Batch {
                    worker: 0,
                    results: vec![result(id, 1)],
                    revoked: Revoked::default(),
                    reply,
                };
                assert!(sender.send(batch).await.is_ok());
                assert_eq!(stored.await, Ok(false));
            }
        };
        let (outcome, ()) = tokio::join!(publisher(sink, &cancel_token).run(receiver), workers);
        outcome.expect("a clean end");
        assert_eq!(*published.lock().expect("no poisoned lock"), [vec!["a"]]);
    }
}
