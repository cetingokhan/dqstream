// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What a sink is given: every result, or only those that did not pass.
//!
//! The choice is the sink's `publish` setting, read by the engine. A filtered batch with nothing
//! left is not an error: the sink is not called, and the position is committed as usual.

use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};

use crate::config::Publish;

/// A sink that is given only the results it asked for.
pub(crate) struct Filtered {
    /// Where what is left goes.
    inner: Box<dyn Output>,
    /// What to let through.
    publish: Publish,
}

impl Filtered {
    /// Wraps `inner` so that it is given only what `publish` includes.
    ///
    /// # Arguments
    ///
    /// * `inner` - the sink.
    /// * `publish` - which results it asked for.
    #[must_use]
    pub(crate) fn new(inner: Box<dyn Output>, publish: Publish) -> Self {
        Self { inner, publish }
    }
}

impl Output for Filtered {
    fn writes(&self) -> Vec<std::path::PathBuf> {
        self.inner.writes()
    }

    fn writes_to(&self) -> Option<String> {
        self.inner.writes_to()
    }

    fn memory_bound(&self) -> Option<usize> {
        self.inner.memory_bound()
    }

    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if self.publish == Publish::All {
                return self.inner.publish(results).await;
            }
            let taken: Vec<CheckResult> = results
                .iter()
                .filter(|result| self.publish.includes(result.status))
                .cloned()
                .collect();
            if taken.is_empty() {
                return Ok(());
            }
            self.inner.publish(&taken).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use dqstream_sdk::{BoxFuture, CheckResult, Error, Output};

    use super::Filtered;
    use crate::config::Publish;

    /// Builds a result of one window, with the given status.
    fn result(id: &str, status: &str) -> CheckResult {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1, "id": id, "pipeline": "p",
            "window": {
                "stream": "s", "lane": 0, "first_position": "0", "last_position": "9",
                "record_count": 10, "start_time": null, "end_time": null,
                "close_reason": "count"
            },
            "target": "f", "check": { "name": "c", "kind": "k" },
            "status": status, "severity": "critical", "observed": null, "threshold": null,
            "records": { "evaluated": 10, "malformed": 0 }, "message": "", "details": {}
        }))
        .expect("a result")
    }

    /// The ids a sink was given.
    type Ids = Arc<Mutex<Vec<String>>>;

    fn ids(taken: &Ids) -> Vec<String> {
        taken.lock().expect("not poisoned").clone()
    }

    /// Notes the ids it is given.
    struct Taking(Ids);

    impl Output for Taking {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            self.0
                .lock()
                .expect("not poisoned")
                .extend(results.iter().map(|r| r.id.clone()));
            Box::pin(async { Ok(()) })
        }
    }

    /// A sink wrapped to take what `publish` includes, and what it was given.
    fn wrapped(publish: Publish) -> (Filtered, Ids) {
        let taken = Ids::default();
        (
            Filtered::new(Box::new(Taking(Arc::clone(&taken))), publish),
            taken,
        )
    }

    #[tokio::test]
    async fn all_hands_every_result_over() {
        let (mut sink, taken) = wrapped(Publish::All);

        sink.publish(&[
            result("a", "passed"),
            result("b", "failed"),
            result("c", "error"),
        ])
        .await
        .expect("published");

        assert_eq!(ids(&taken), ["a", "b", "c"]);
    }

    #[tokio::test]
    async fn failed_hands_over_only_the_failed_results() {
        let (mut sink, taken) = wrapped(Publish::Failed);

        sink.publish(&[
            result("a", "passed"),
            result("b", "failed"),
            result("c", "error"),
        ])
        .await
        .expect("published");

        assert_eq!(ids(&taken), ["b"]);
    }

    #[tokio::test]
    async fn problems_hands_over_the_failed_and_error_results() {
        let (mut sink, taken) = wrapped(Publish::Problems);

        sink.publish(&[
            result("a", "passed"),
            result("b", "failed"),
            result("c", "error"),
        ])
        .await
        .expect("published");

        assert_eq!(ids(&taken), ["b", "c"]);
    }

    #[tokio::test]
    async fn a_batch_with_nothing_left_is_not_an_error() {
        let (mut sink, taken) = wrapped(Publish::Failed);

        sink.publish(&[result("a", "passed"), result("c", "error")])
            .await
            .expect("nothing to write is not an error");

        assert_eq!(ids(&taken), Vec::<String>::new());
    }
}
