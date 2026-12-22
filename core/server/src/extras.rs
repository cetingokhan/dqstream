// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Optional sinks and notifiers: fed from bounded queues, and never waited for.
//!
//! The pipeline hands each of them the results after the required sinks have stored them. If a
//! queue is full the results are dropped and logged, and a failing one loses what it was given:
//! none of this holds up reading, publishing or committing.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dqstream_sdk::{CheckResult, Notifier, Output};
use tokio::{
    sync::mpsc::{self, error::TrySendError},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// Batches that wait for one receiver. Each holds the results of the windows that closed
/// together, which are shared between the receivers, so a stuck one holds back this many
/// batches at most.
pub(crate) const QUEUE: usize = 8;

/// The longest a receiver that cannot keep up is logged about: once per this, with a count.
const WARN_EVERY: Duration = Duration::from_secs(30);

/// How long the receivers get, when the pipeline stops, to take what is queued and to finish the
/// call they are in. What is left after that is dropped.
const GRACE: Duration = Duration::from_secs(5);

/// What takes the results of a queue.
pub enum Receiver {
    /// An optional sink: gets every result.
    Output(Box<dyn Output>),
    /// A notifier: gets the results of checks that alert.
    Notifier(Box<dyn Notifier>),
}

impl std::fmt::Debug for Receiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Output(_) => "Receiver::Output",
            Self::Notifier(_) => "Receiver::Notifier",
        })
    }
}

/// A receiver and the name its logs go by, not started yet.
#[derive(Debug)]
pub struct Extra {
    /// For logs, such as `sinks[1] (file)`.
    pub label: String,
    /// What takes the results.
    pub receiver: Receiver,
}

/// The queue of one started receiver.
struct Queue {
    /// For logs.
    label: String,
    /// Takes only the results of checks that alert.
    alerts_only: bool,
    /// Where batches wait for the task.
    sender: mpsc::Sender<Arc<[CheckResult]>>,
    /// Gives the batches to the receiver, one after the other.
    task: JoinHandle<()>,
    /// Results dropped since it was last logged.
    dropped: u64,
    /// When that was.
    warned_at: Option<Instant>,
}

/// The started receivers of one pipeline.
pub(crate) struct Extras {
    /// Name of the pipeline, for logs.
    pipeline: String,
    /// One for each receiver.
    queues: Vec<Queue>,
    /// Cancelled to give up on what the receivers are doing, once they have had their time.
    cancel: CancellationToken,
}

impl Extras {
    /// Starts a task for each receiver on the current Tokio runtime.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - name of the pipeline, for logs.
    /// * `extras` - the receivers.
    pub(crate) fn start(pipeline: &str, extras: Vec<Extra>) -> Self {
        let cancel = CancellationToken::new();
        let queues = extras
            .into_iter()
            .map(|Extra { label, receiver }| {
                let (sender, batches) = mpsc::channel(QUEUE);
                let alerts_only = matches!(receiver, Receiver::Notifier(_));
                let task = tokio::spawn(serve(
                    pipeline.to_string(),
                    label.clone(),
                    receiver,
                    batches,
                    cancel.clone(),
                ));
                Queue {
                    label,
                    alerts_only,
                    sender,
                    task,
                    dropped: 0,
                    warned_at: None,
                }
            })
            .collect();
        Self {
            pipeline: pipeline.to_string(),
            queues,
            cancel,
        }
    }

    /// Queues the results for every receiver, without waiting.
    ///
    /// # Arguments
    ///
    /// * `results` - what the required sinks stored.
    pub(crate) fn offer(&mut self, results: Vec<CheckResult>) {
        if results.is_empty() || self.queues.is_empty() {
            return;
        }
        let all: Arc<[CheckResult]> = results.into();
        let alerts: Option<Arc<[CheckResult]>> = if self.queues.iter().any(|q| q.alerts_only) {
            let firing: Vec<CheckResult> = all
                .iter()
                .filter(|result| result.alert.as_ref().is_some_and(|alert| alert.firing))
                .cloned()
                .collect();
            (!firing.is_empty()).then(|| firing.into())
        } else {
            None
        };
        for queue in &mut self.queues {
            let batch = if queue.alerts_only {
                match &alerts {
                    Some(alerts) => alerts,
                    None => continue,
                }
            } else {
                &all
            };
            match queue.sender.try_send(Arc::clone(batch)) {
                Ok(()) => {}
                // Only a task that ended, after a panic, closes its queue meanwhile.
                Err(TrySendError::Closed(lost) | TrySendError::Full(lost)) => {
                    queue.dropped += lost.len() as u64;
                    if queue.warned_at.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                        warn!(
                            pipeline = %self.pipeline,
                            target = %queue.label,
                            results = queue.dropped,
                            "Cannot take the results, they are dropped"
                        );
                        queue.dropped = 0;
                        queue.warned_at = Some(Instant::now());
                    }
                }
            }
        }
    }

    /// Lets the receivers take what is queued, for [`GRACE`] at most, and then gives up on what
    /// they are doing and waits for their tasks.
    pub(crate) async fn finish(self) {
        let Self {
            pipeline,
            queues,
            cancel,
        } = self;
        let mut tasks = Vec::new();
        for Queue {
            label,
            sender,
            task,
            ..
        } in queues
        {
            // A closed queue ends its task once it is empty.
            drop(sender);
            tasks.push((label, task));
        }
        let deadline = tokio::time::Instant::now() + GRACE;
        for (label, mut task) in tasks {
            let ended = if let Ok(ended) = tokio::time::timeout_at(deadline, &mut task).await {
                ended
            } else {
                // From now on every call is given up on.
                cancel.cancel();
                task.await
            };
            if let Err(error) = ended
                && error.is_panic()
            {
                warn!(pipeline = %pipeline, target = %label, "Stopped by a panic");
            }
        }
    }
}

/// Gives the batches to one receiver until its queue is closed or `cancel` is.
///
/// # Arguments
///
/// * `pipeline` - name of the pipeline, for logs.
/// * `label` - what to call the receiver in logs.
/// * `receiver` - takes the results.
/// * `batches` - the queue.
/// * `cancel` - cancel it to stop, also during a call.
async fn serve(
    pipeline: String,
    label: String,
    mut receiver: Receiver,
    mut batches: mpsc::Receiver<Arc<[CheckResult]>>,
    cancel: CancellationToken,
) {
    loop {
        // Until its queue is closed and empty, which is when the pipeline stops.
        let batch = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            batch = batches.recv() => match batch {
                Some(batch) => batch,
                None => return,
            },
        };
        let delivered = async {
            match &mut receiver {
                Receiver::Output(output) => output.publish(&batch).await,
                Receiver::Notifier(notifier) => notifier.notify(&batch).await,
            }
        };
        let outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            outcome = delivered => outcome,
        };
        if let Err(error) = outcome {
            warn!(pipeline = %pipeline, target = %label, %error,
                  results = batch.len(), "Not delivered, results dropped");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use dqstream_sdk::{BoxFuture, CheckResult, Error, Notifier, Output};
    use tokio::{sync::Notify, time::Instant};

    use super::{Extra, Extras, GRACE, QUEUE, Receiver};

    /// A result of one window, which alerts or not.
    fn result(id: &str, firing: Option<bool>) -> CheckResult {
        let mut value = serde_json::json!({
            "schema_version": 1, "id": id, "pipeline": "p",
            "window": {
                "stream": "s", "lane": 0, "first_position": "0", "last_position": "9",
                "record_count": 10, "start_time": null, "end_time": null,
                "close_reason": "count"
            },
            "target": "f", "check": { "name": "c", "kind": "k" },
            "status": "failed", "severity": "critical", "observed": null, "threshold": null,
            "records": { "evaluated": 10, "malformed": 0 }, "message": "", "details": {}
        });
        if let Some(firing) = firing {
            value["alert"] = serde_json::json!({ "consecutive_failures": 2, "firing": firing });
        }
        serde_json::from_value(value).expect("a result")
    }

    /// The ids a receiver was given.
    type Ids = Arc<Mutex<Vec<String>>>;

    fn ids(taken: &Ids) -> Vec<String> {
        taken.lock().expect("not poisoned").clone()
    }

    /// Notes the ids it is given, and answers with the given error, if any.
    struct Taking(Ids, Option<fn() -> Error>);

    impl Output for Taking {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            self.0
                .lock()
                .expect("not poisoned")
                .extend(results.iter().map(|r| r.id.clone()));
            let outcome = self.1.map_or(Ok(()), |error| Err(error()));
            Box::pin(async { outcome })
        }
    }

    impl Notifier for Taking {
        fn notify<'a>(&'a mut self, alerts: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            self.publish(alerts)
        }
    }

    /// Takes nothing until released, and then fails.
    struct Stuck(Arc<Notify>);

    impl Output for Stuck {
        fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            let release = Arc::clone(&self.0);
            Box::pin(async move {
                release.notified().await;
                Err(Error::Transient("gone".to_string()))
            })
        }
    }

    fn extra(label: &str, receiver: Receiver) -> Extra {
        Extra {
            label: label.to_string(),
            receiver,
        }
    }

    fn output(taken: &Ids) -> Receiver {
        Receiver::Output(Box::new(Taking(Arc::clone(taken), None)))
    }

    /// Waits, with a deadline, until `taken` holds `count` ids.
    async fn until(taken: &Ids, count: usize) {
        let started = Instant::now();
        while ids(taken).len() < count {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{:?}",
                ids(taken)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn gives_an_optional_sink_everything_and_a_notifier_only_what_alerts() {
        let (sink, notified) = (Ids::default(), Ids::default());
        let mut extras = Extras::start(
            "p",
            vec![
                extra("sink", output(&sink)),
                extra(
                    "notifier",
                    Receiver::Notifier(Box::new(Taking(Arc::clone(&notified), None))),
                ),
            ],
        );

        extras.offer(vec![
            result("a", None),
            result("b", Some(false)),
            result("c", Some(true)),
        ]);
        until(&sink, 3).await;
        until(&notified, 1).await;
        extras.finish().await;

        assert_eq!(ids(&sink), ["a", "b", "c"]);
        assert_eq!(ids(&notified), ["c"]);
    }

    #[tokio::test]
    async fn calls_a_notifier_only_when_something_alerts() {
        let (notified, marker) = (Ids::default(), Ids::default());
        let mut extras = Extras::start(
            "p",
            vec![
                extra(
                    "notifier",
                    Receiver::Notifier(Box::new(Taking(Arc::clone(&notified), None))),
                ),
                extra("marker", output(&marker)),
            ],
        );

        extras.offer(vec![result("a", None), result("b", Some(false))]);
        // Whatever was going to reach the notifier has by the time the other one has its own.
        until(&marker, 2).await;
        extras.finish().await;

        assert_eq!(ids(&notified), Vec::<String>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn never_waits_for_a_receiver_that_cannot_keep_up() {
        let release = Arc::new(Notify::new());
        let taken = Ids::default();
        let mut extras = Extras::start(
            "p",
            vec![
                extra("stuck", Receiver::Output(Box::new(Stuck(release)))),
                extra("fine", output(&taken)),
            ],
        );

        // More than the queue holds, none of it waited for.
        let offered = QUEUE + 5;
        for at in 0..offered {
            extras.offer(vec![result(&at.to_string(), None)]);
            until(&taken, at + 1).await;
        }

        // The receiver that works has everything; the stuck one did not hold it back.
        assert_eq!(ids(&taken).len(), offered);
        tokio::time::timeout(GRACE * 2, extras.finish())
            .await
            .expect("finishing does not wait for the call for ever");
    }

    #[tokio::test]
    async fn goes_on_after_a_receiver_failed_whatever_the_error() {
        for error in [
            (|| Error::Permanent("refused".to_string())) as fn() -> Error,
            || Error::Transient("down".to_string()),
        ] {
            let tried = Ids::default();
            let mut extras = Extras::start(
                "p",
                vec![
                    extra(
                        "failing",
                        Receiver::Output(Box::new(Taking(Arc::clone(&tried), Some(error)))),
                    ),
                    extra(
                        "failing notifier",
                        Receiver::Notifier(Box::new(Taking(Arc::clone(&tried), Some(error)))),
                    ),
                ],
            );

            extras.offer(vec![result("a", Some(true))]);
            until(&tried, 2).await;
            extras.offer(vec![result("b", Some(true))]);
            until(&tried, 4).await;
            extras.finish().await;

            // Each was given each batch once: nothing is tried again.
            assert_eq!(ids(&tried).len(), 4, "{:?}", ids(&tried));
        }
    }

    #[tokio::test]
    async fn gives_the_receivers_what_is_queued_when_the_pipeline_stops() {
        let taken = Ids::default();
        let mut extras = Extras::start("p", vec![extra("sink", output(&taken))]);

        extras.offer(vec![result("a", None)]);
        extras.offer(vec![result("b", None)]);
        extras.finish().await;

        assert_eq!(ids(&taken), ["a", "b"]);
    }

    #[tokio::test(start_paused = true)]
    async fn gives_up_on_a_call_that_does_not_end_when_the_pipeline_stops() {
        let release = Arc::new(Notify::new());
        let mut extras = Extras::start(
            "p",
            vec![extra("stuck", Receiver::Output(Box::new(Stuck(release))))],
        );
        extras.offer(vec![result("a", None)]);
        tokio::task::yield_now().await;

        // The paused clock moves on by itself while everything waits.
        tokio::time::timeout(GRACE * 2, extras.finish())
            .await
            .expect("finishing gives up on the call");
    }
}
