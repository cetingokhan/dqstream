// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The per-pipeline loop: read, check, publish, save the state, then commit.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use dqstream_processor::{ClosedWindow, Processor};
use dqstream_sdk::{CheckResult, Error, Output, RecordHandler, Source};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    extras::{Extra, Extras},
    health::{Health, Reporter},
    metrics::{Meter, Metered},
    publisher::{Batch, Publisher, Revoked},
    state::{Snapshot, State, StateStore},
};

/// Most records taken from the source before results are published.
pub(crate) const MAX_BATCH: usize = 10_000;

/// Least time between two commits of positions, because a commit is a request to the broker and
/// two file syncs of the state. A restart or a rebalance reads again what was published since the
/// last commit: about this much of the stream. A commit that is due waits until the source hands
/// back, so on a quiet one up to the length of a poll (5 s for Kafka), and longer while it fails.
const COMMIT_EVERY: Duration = Duration::from_millis(500);

/// Failed commits in a row after which the pipeline counts as retrying. One or two are common,
/// as during a rebalance.
const FAILED_COMMITS: u32 = 3;

/// Waits between attempts to read or publish: doubling from the first to the second.
pub(crate) const RETRY: (Duration, Duration) =
    (Duration::from_millis(500), Duration::from_secs(30));

/// How long a source has to be quiet after an error before it counts as recovered. A broker
/// that cannot be reached reports errors more often than this.
const RECOVERED_AFTER: Duration = Duration::from_secs(60);

/// How long publishing may take before the source is told to stand by.
const STAND_BY_AFTER: Duration = Duration::from_secs(1);

/// Runs one pipeline: its workers, which read, check and commit, and the publisher that stores the
/// results of all of them.
pub struct PipelineRunner {
    /// Name of the pipeline.
    name: String,
    /// For each worker, where its records come from and its windows and checks.
    workers: Vec<(Box<dyn Source>, Processor)>,
    /// The sinks that have to store the results, by the name logs call them. At least one.
    outputs: Vec<(String, Box<dyn Output>)>,
    /// Optional sinks and notifiers, started with the pipeline.
    extras: Vec<Extra>,
    /// Cancelled to stop the pipeline, from outside or because a part of it failed.
    cancel_token: CancellationToken,
    /// Says what the pipeline is doing; each part of it gets one of its own.
    reporter: Reporter,
    /// Keeps what has to survive a restart, if anything has to.
    state: Option<Box<dyn StateStore>>,
    /// Most lanes the estimate of the memory budget holds for.
    lanes_in_budget: Option<usize>,
    /// What `/metrics` says of the pipeline, if metrics are served. One for the whole pipeline:
    /// its workers and its publisher count in it, and the series of its lanes go when it is
    /// dropped.
    metered: Option<Metered>,
}

/// How many lanes the workers of a pipeline read, held against the memory budget.
#[derive(Debug)]
struct Lanes {
    /// Of all workers. A worker that lost a lane says so at the end of its poll, so while lanes
    /// move some can be counted twice.
    read: AtomicUsize,
    /// Most the estimate holds for, if there is a budget.
    fits: Option<usize>,
    /// More were read, and that was logged.
    warned: AtomicBool,
}

impl Lanes {
    /// Counts what one worker reads now. Returns how many all of them read and how many fit, the
    /// first time that those are too many.
    ///
    /// # Arguments
    ///
    /// * `before` - what the worker read when it was last counted.
    /// * `now` - what it reads now.
    fn changed(&self, before: usize, now: usize) -> Option<(usize, usize)> {
        let fits = self.fits?;
        if before == now {
            return None;
        }
        // In one step, so that no other worker sees the lanes of this one twice. It wraps, as an
        // atomic addition does, if there are fewer now.
        let change = now.wrapping_sub(before);
        let read = self.read.fetch_add(change, Ordering::Relaxed);
        let read = read.wrapping_add(change);
        (read > fits && !self.warned.swap(true, Ordering::Relaxed)).then_some((read, fits))
    }
}

/// Reads a share of the lanes, checks the records, hands the results over and commits.
struct Worker {
    /// Name of the pipeline.
    name: String,
    /// Its number among the workers of the pipeline, from 0.
    number: usize,
    /// Told which lanes this worker lost, if metrics are served.
    meter: Option<Arc<Meter>>,
    /// Where the records come from.
    source: Box<dyn Source>,
    /// Windows and checks of the lanes it reads.
    processor: Processor,
    /// Cancelled when the pipeline stops.
    cancel_token: CancellationToken,
    /// Says what this worker is doing.
    reporter: Reporter,
    /// Takes the results.
    publisher: mpsc::Sender<Batch>,
    /// Keeps what has to survive a restart, if anything has to. Shared by the workers.
    state: Option<Arc<State>>,
    /// Positions whose results are published and that wait to be committed, by lane.
    pending: BTreeMap<u32, u128>,
    /// When positions were last committed, or a commit was last tried; `None` until then.
    committed_at: Option<tokio::time::Instant>,
    /// Commits that failed since the last one that worked.
    failed_commits: u32,
    /// Shared by the workers.
    lanes: Arc<Lanes>,
    /// How many of those are of this worker.
    own_lanes: usize,
}

/// A worker that has ended.
struct Ended {
    /// Kept until all have ended: without it, the lanes would move to a worker that is stopping.
    _source: Box<dyn Source>,
    /// Records of windows that were not completed.
    open: u64,
    /// Why it ended.
    outcome: Result<(), Error>,
}

impl std::fmt::Debug for PipelineRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineRunner")
            .field("pipeline", &self.name)
            .finish_non_exhaustive()
    }
}

impl PipelineRunner {
    /// Puts the parts of a pipeline together.
    ///
    /// # Arguments
    ///
    /// * `name` - name of the pipeline, for logs.
    /// * `source` - where records come from.
    /// * `outputs` - the sinks the pipeline waits for, each with the name logs call it by. While
    ///   one of them fails nothing is read, and nothing is committed until all have stored the
    ///   results.
    /// * `processor` - the windows and checks of this pipeline.
    /// * `cancel_token` - cancel it to stop the pipeline. The pipeline never cancels it itself.
    #[must_use]
    pub fn new(
        name: String,
        source: Box<dyn Source>,
        outputs: Vec<(String, Box<dyn Output>)>,
        processor: Processor,
        cancel_token: CancellationToken,
    ) -> Self {
        let reporter = Health::default().reporter(&name);
        Self {
            name,
            workers: vec![(source, processor)],
            outputs,
            extras: Vec::new(),
            cancel_token,
            reporter,
            state: None,
            lanes_in_budget: None,
            metered: None,
        }
    }

    /// Adds a worker, which reads the stream along with the others.
    ///
    /// # Arguments
    ///
    /// * `source` - built like that of the first worker, and all of them told to share.
    /// * `processor` - the same windows and checks.
    pub(crate) fn with_worker(mut self, source: Box<dyn Source>, mut processor: Processor) -> Self {
        if let Some((_, first)) = self.workers.first() {
            processor.count_with(first);
        }
        self.workers.push((source, processor));
        self
    }

    /// Reports what the pipeline is doing to `reporter`; without this, nobody is told.
    ///
    /// # Arguments
    ///
    /// * `reporter` - records that the pipeline stopped when the runner is dropped.
    #[must_use]
    pub fn reporting(mut self, reporter: Reporter) -> Self {
        self.reporter = reporter;
        self
    }

    /// Adds optional sinks and notifiers, which are fed after the required sinks have stored the
    /// results and never waited for.
    ///
    /// # Arguments
    ///
    /// * `extras` - started when the pipeline runs, and stopped when it ends.
    #[must_use]
    pub fn also_feeding(mut self, extras: Vec<Extra>) -> Self {
        self.extras = extras;
        self
    }

    /// Warns, once, if more than `lanes` lanes are read, which is as many as the memory budget
    /// was found to hold.
    ///
    /// # Arguments
    ///
    /// * `lanes` - the most lanes of this pipeline the estimate fits; `None` without a budget.
    pub(crate) fn within_budget(mut self, lanes: Option<usize>) -> Self {
        self.lanes_in_budget = lanes;
        self
    }

    /// Keeps the failing windows in a row in `state`; without this, they are counted from zero
    /// after a restart.
    ///
    /// # Arguments
    ///
    /// * `state` - loaded when the pipeline starts, and saved before positions are committed.
    #[must_use]
    pub fn keeping(mut self, state: Box<dyn StateStore>) -> Self {
        self.state = Some(state);
        self
    }

    /// Counts what the pipeline stores, for `/metrics`.
    ///
    /// # Arguments
    ///
    /// * `metered` - where it counts; `None` if metrics are not served.
    pub(crate) fn measured(mut self, metered: Option<Metered>) -> Self {
        self.metered = metered;
        self
    }

    /// Runs until cancelled. If a part of the pipeline fails for good, all of it stops.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the pipeline. Nothing is committed past the last window
    /// whose results were published.
    pub async fn run(&mut self) -> Result<(), Error> {
        info!(pipeline = %self.name, workers = self.workers.len(), "Pipeline started");
        if let Err(e) = self.restore().await {
            error!(pipeline = %self.name, error = %e, "Pipeline stopping");
            info!(pipeline = %self.name, "Pipeline stopped");
            return Err(e);
        }
        let (workers, publisher, batches) = self.start();
        let mut running = JoinSet::new();
        for worker in workers {
            running.spawn(worker.run());
        }
        let cancel_token = &self.cancel_token;
        let working = async {
            let mut ended = Vec::new();
            while let Some(worker) = running.join_next().await {
                if !matches!(
                    &worker,
                    Ok(Ended {
                        outcome: Ok(()),
                        ..
                    })
                ) {
                    cancel_token.cancel();
                }
                ended.push(worker);
            }
            ended
        };
        // The publisher ends once the workers have.
        let (outcome, ended) = tokio::join!(publisher.run(batches), working);

        let mut open = 0;
        // First what the sinks said: the workers only know that nothing was stored.
        let mut failures: Vec<Error> = outcome.err().into_iter().collect();
        for worker in ended {
            match worker {
                Ok(worker) => {
                    open += worker.open;
                    failures.extend(worker.outcome.err());
                }
                Err(e) => failures.push(Error::Permanent(format!("a worker failed: {e}"))),
            }
        }
        for e in &failures {
            error!(pipeline = %self.name, error = %e, "Pipeline stopping");
        }
        if open > 0 {
            info!(pipeline = %self.name, records = open, "Unfinished windows will be read again");
        }
        info!(pipeline = %self.name, "Pipeline stopped");
        failures.into_iter().next().map_or(Ok(()), Err)
    }

    /// Takes over the state an earlier run saved, for all workers.
    async fn restore(&mut self) -> Result<(), Error> {
        let (Some(state), Some((source, processor))) = (&mut self.state, self.workers.first_mut())
        else {
            return Ok(());
        };
        let Some(saved) = state.load().await? else {
            return Ok(());
        };
        if saved.pipeline != self.name || saved.stream != source.stream() {
            return Err(Error::Permanent(format!(
                "{} was saved by pipeline '{}' reading '{}'; move it away to count from zero",
                state.location(),
                saved.pipeline,
                saved.stream
            )));
        }
        processor.restore_alert_counters(saved.alerts);
        Ok(())
    }

    /// Makes the workers and the publisher they send their results to.
    fn start(&mut self) -> (Vec<Worker>, Publisher, mpsc::Receiver<Batch>) {
        // One of its own, so that a failure stops this pipeline and no other.
        self.cancel_token = self.cancel_token.child_token();
        // Each worker waits for the reply to its batch, so nobody waits for room.
        let (sender, batches) = mpsc::channel(self.workers.len().max(1));
        let lanes = Arc::new(Lanes {
            read: AtomicUsize::new(0),
            fits: self.lanes_in_budget,
            warned: AtomicBool::new(false),
        });
        let state = self.state.take().map(|store| Arc::new(State::new(store)));
        let meter = self.metered.as_ref().map(Metered::meter);
        let workers = std::mem::take(&mut self.workers)
            .into_iter()
            .enumerate()
            .map(|(number, (source, processor))| Worker {
                name: self.name.clone(),
                number,
                meter: meter.cloned(),
                source,
                processor,
                cancel_token: self.cancel_token.clone(),
                reporter: self.reporter.part(),
                publisher: sender.clone(),
                state: state.clone(),
                pending: BTreeMap::new(),
                committed_at: None,
                failed_commits: 0,
                lanes: Arc::clone(&lanes),
                own_lanes: 0,
            })
            .collect();
        let publisher = Publisher {
            pipeline: self.name.clone(),
            outputs: std::mem::take(&mut self.outputs),
            extras: Extras::start(&self.name, std::mem::take(&mut self.extras), meter),
            cancel_token: self.cancel_token.clone(),
            reporter: self.reporter.part(),
            meter: meter.cloned(),
        };
        (workers, publisher, batches)
    }
}

impl Worker {
    /// Works until cancelled or failed.
    async fn run(mut self) -> Ended {
        let outcome = self.consume().await;
        Ended {
            open: self.processor.open_records(),
            _source: self.source,
            outcome,
        }
    }

    /// Counts the lanes this worker reads now, and warns, once for the pipeline, if all workers
    /// together read more than the memory budget holds.
    fn count_lanes(&mut self) {
        let before = std::mem::replace(&mut self.own_lanes, self.processor.lanes());
        if let Some((lanes, fits)) = self.lanes.changed(before, self.own_lanes) {
            warn!(
                pipeline = %self.name,
                lanes,
                fits,
                "Reading more partitions than the memory budget holds by estimate"
            );
        }
    }

    /// Reads and delivers until cancelled or failed, waiting longer after each source error in a row.
    async fn consume(&mut self) -> Result<(), Error> {
        let mut wait = RETRY.0;
        let mut failed_at = None::<Instant>;
        loop {
            let polled = tokio::select! {
                biased;

                () = self.cancel_token.cancelled() => break,

                polled = self.source.poll(MAX_BATCH, &mut self.processor) => polled,
            };
            if let Some(failure) = self.processor.take_failure() {
                return Err(failure);
            }
            self.count_lanes();
            let failed = match polled {
                Ok(count) => {
                    if count == 0 {
                        debug!(pipeline = %self.name, "Source idle, polling again");
                    }
                    wait = RETRY.0;
                    if count > 0 || failed_at.is_none_or(|at| at.elapsed() >= RECOVERED_AFTER) {
                        failed_at = None;
                        self.reporter.reading(false);
                    }
                    self.processor.close_idle(Instant::now());
                    false
                }
                Err(Error::Transient(e)) => {
                    warn!(pipeline = %self.name, error = %e, "Source error, polling again");
                    failed_at = Some(Instant::now());
                    self.reporter.reading(true);
                    // A source that cannot be read is not the same as one with no data.
                    self.processor.restart_idle_clocks();
                    true
                }
                Err(e) => return Err(e),
            };
            self.deliver().await?;
            if failed {
                tokio::select! {
                    () = self.cancel_token.cancelled() => break,
                    () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY.1),
                }
            }
        }
        // A window may have been completed by the poll that was interrupted.
        self.deliver().await?;
        self.commit(true).await
    }

    /// Publishes the completed windows, and commits the positions of what is published once
    /// [`COMMIT_EVERY`] has passed since the last commit.
    async fn deliver(&mut self) -> Result<(), Error> {
        let windows = self.processor.take_closed();
        if !windows.is_empty() {
            let mut positions = BTreeMap::new();
            let mut results = Vec::new();
            for ClosedWindow {
                lane,
                last_position,
                record_count,
                results: window_results,
            } in windows
            {
                debug!(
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
            // Before the publisher counts the new windows: the series of a lane that was taken
            // away and given back would go with those of before.
            self.drop_taken_away();
            if !results.is_empty() && !self.publish(results, &mut positions).await? {
                return Ok(());
            }
            // Before the new positions come in: a lane that was taken away and given back would
            // lose them along with those of before.
            self.drop_taken_away();
            self.pending.extend(positions);
        }
        self.commit(false).await
    }

    /// Saves the state and then commits the published positions, if `now` is asked for or the
    /// time has come. The results are stored before this, so a failure only means they are read
    /// again.
    ///
    /// # Arguments
    ///
    /// * `now` - commit even if the last commit was not long ago, as at the end.
    async fn commit(&mut self, now: bool) -> Result<(), Error> {
        self.drop_taken_away();
        let due = now
            || self
                .committed_at
                .is_none_or(|at| at.elapsed() >= COMMIT_EVERY);
        if self.pending.is_empty() || !due {
            return Ok(());
        }
        let started = Instant::now();
        let committed = self.save_and_commit().await;
        // Records were not asked for meanwhile, so no lane was seen to be quiet.
        if started.elapsed() >= STAND_BY_AFTER {
            self.processor.restart_idle_clocks();
        }
        committed
    }

    /// Forgets the positions of lanes that were taken away.
    fn drop_taken_away(&mut self) {
        for lane in self.processor.take_revoked() {
            if let Some(meter) = &self.meter {
                meter.forget(self.number, lane);
            }
            // Nothing is left to commit, so nothing is failing.
            if self.pending.remove(&lane).is_some() && self.pending.is_empty() {
                self.failed_commits = 0;
                self.reporter.committing(false);
            }
        }
    }

    /// Saves the state, if any is kept. A save can be tried for a long time, so the source is
    /// told to stand by meanwhile, as while publishing. Returns `false` if cancelled first.
    ///
    /// The state has the counts of all workers. One that waited while another saved does not save
    /// again if its own counts were in there.
    async fn save_state(&mut self) -> Result<bool, Error> {
        let Self {
            name,
            source,
            processor,
            cancel_token,
            reporter,
            state,
            ..
        } = self;
        let Some(state) = state else {
            return Ok(true);
        };
        let stream = source.stream().to_string();
        let mut revoked = Vec::new();
        let mut note = |lanes: &[u32]| revoked.extend_from_slice(lanes);
        let stand_by = async {
            tokio::time::sleep(STAND_BY_AFTER).await;
            source.stand_by(&mut note).await
        };
        let counted = &mut *processor;
        let saving = async move {
            let Some(mut turn) = state.turn().await else {
                return Ok(true);
            };
            if state.gave_up() {
                return Ok(false);
            }
            let snapshot = Snapshot::new(name.clone(), stream, counted.alert_counters());
            let saved = save(name, turn.store(), cancel_token, reporter, &snapshot).await?;
            if saved {
                turn.done();
            } else {
                state.give_up();
            }
            Ok(saved)
        };
        let saved = tokio::select! {
            biased;
            saved = saving => saved,
            error = stand_by => Err(error),
        };
        processor.revoked(&revoked);
        saved
    }

    /// The rest of [`Worker::commit`], once there is something to commit and it is due.
    async fn save_and_commit(&mut self) -> Result<(), Error> {
        if !self.save_state().await? {
            return Ok(());
        }
        // A lane may have been taken away while the state was saved.
        self.drop_taken_away();
        if self.pending.is_empty() {
            return Ok(());
        }
        let positions: Vec<(u32, u128)> = self.pending.iter().map(|(l, p)| (*l, *p)).collect();
        match self.source.commit(&positions).await {
            Ok(()) => {
                self.pending.clear();
                self.committed_at = Some(tokio::time::Instant::now());
                self.failed_commits = 0;
                self.reporter.committing(false);
                for (lane, position) in positions {
                    self.processor.committed(lane, position);
                }
            }
            // The next commit covers these; at worst the windows are read again.
            Err(Error::Transient(e)) => {
                // Spaced like the commits that work, so that the count is of attempts over time.
                self.committed_at = Some(tokio::time::Instant::now());
                self.failed_commits = self.failed_commits.saturating_add(1);
                warn!(
                    pipeline = %self.name,
                    error = %e,
                    failed = self.failed_commits,
                    "Commit failed"
                );
                if self.failed_commits >= FAILED_COMMITS {
                    self.reporter.committing(true);
                }
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Has the results stored, however long that takes. Returns `false` if cancelled first.
    ///
    /// Nothing is read meanwhile, so memory stays as it is; a source that is kept waiting is
    /// told to stand by. A lane that is taken away meanwhile loses its windows: once the source
    /// has said so, its results are not tried again, and its position is not committed.
    ///
    /// # Arguments
    ///
    /// * `results` - the results of the completed windows.
    /// * `positions` - what to commit after them, by lane.
    async fn publish(
        &mut self,
        results: Vec<CheckResult>,
        positions: &mut BTreeMap<u32, u128>,
    ) -> Result<bool, Error> {
        let started = Instant::now();
        let revoked = Revoked::default();
        let (reply, stored) = oneshot::channel();
        let batch = Batch {
            worker: self.number,
            results,
            revoked: Arc::clone(&revoked),
            reply,
        };
        let Self {
            source, publisher, ..
        } = self;
        let mut note = |lanes: &[u32]| {
            revoked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(lanes);
        };
        let stand_by = async {
            tokio::time::sleep(STAND_BY_AFTER).await;
            source.stand_by(&mut note).await
        };
        let storing = async {
            // Without a reply it is not known what was stored, so nothing may be committed.
            let failed = || Error::Permanent("the results could not be published".into());
            publisher.send(batch).await.map_err(|_| failed())?;
            stored.await.map_err(|_| failed())
        };
        let stored = tokio::select! {
            biased;
            stored = storing => stored,
            error = stand_by => Err(error),
        };
        if started.elapsed() >= STAND_BY_AFTER {
            self.processor.restart_idle_clocks();
        }
        let revoked = std::mem::take(&mut *revoked.lock().unwrap_or_else(PoisonError::into_inner));
        self.processor.revoked(&revoked);
        positions.retain(|lane, _| !revoked.contains(lane));
        stored
    }
}

/// Saves the state, trying again after passing errors. Returns `false` if cancelled first.
///
/// # Arguments
///
/// * `pipeline` - name of the pipeline, for logs.
/// * `state` - where the state goes.
/// * `cancel_token` - cancel it to give up.
/// * `reporter` - told when saving fails and when it works again; it counts as publishing.
/// * `snapshot` - the whole state.
async fn save(
    pipeline: &str,
    state: &mut dyn StateStore,
    cancel_token: &CancellationToken,
    reporter: &mut Reporter,
    snapshot: &Snapshot,
) -> Result<bool, Error> {
    let mut wait = RETRY.0;
    loop {
        match state.save(snapshot).await {
            Ok(()) => {
                reporter.publishing(false);
                return Ok(true);
            }
            Err(Error::Transient(e)) => {
                warn!(pipeline, error = %e, "Cannot save the state, trying again");
                reporter.publishing(true);
            }
            Err(e) => return Err(e),
        }
        tokio::select! {
            () = cancel_token.cancelled() => return Ok(false),
            () = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY.1),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use dqstream_processor::{Processor, TargetSpec, WindowLimits};
    use dqstream_sdk::{
        BoxFuture, CheckResult, Error, Flow, Output, Record, RecordHandler, Source,
    };
    use tokio_util::sync::CancellationToken;

    use super::{PipelineRunner, STAND_BY_AFTER, Worker};
    use crate::{
        config::Publish,
        extras::{Extra, Receiver},
        filter::Filtered,
        health::{Health, State},
        state::{Snapshot, StateStore},
    };

    /// The only sink of a pipeline.
    fn only(output: impl Output + 'static) -> Vec<(String, Box<dyn Output>)> {
        vec![("sinks[0]".to_string(), Box::new(output))]
    }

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
                assert_eq!(
                    handler.record(Record::new(3, 9 - self.left, Some(b"{}"))),
                    Flow::Continue
                );
                Ok(1)
            })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            for (lane, position) in positions {
                note(&self.calls, format!("commit {lane} {position}"));
            }
            Box::pin(async { Ok(()) })
        }

        fn stand_by<'a>(
            &'a mut self,
            _: &'a mut (dyn FnMut(&[u32]) + Send),
        ) -> BoxFuture<'a, Error> {
            note(&self.calls, "stand by");
            Box::pin(std::future::pending())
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
        let output = Flaky {
            errors,
            calls: Arc::clone(&calls),
        };
        run_into(only(output), Vec::new(), calls).await
    }

    /// Like [`run`], into the given sinks and extras.
    async fn run_into(
        outputs: Vec<(String, Box<dyn Output>)>,
        extras: Vec<Extra>,
        calls: Calls,
    ) -> (Result<(), Error>, Vec<String>) {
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
            outputs,
            Processor::new(
                "p",
                "s",
                WindowLimits {
                    records: Some(2),
                    ..WindowLimits::default()
                },
                targets,
            )
            .expect("a valid configuration"),
            stop,
        )
        .also_feeding(extras);
        let outcome = runner.run().await;
        let calls = calls.lock().expect("no poisoned lock").clone();
        (outcome, calls)
    }

    mod counting {
        use dqstream_processor::{CheckSpec, ViolationSettings};
        use dqstream_sdk::{Check, Observation, Outcome, RecordVerdict, Severity, Status};

        struct Nothing;

        impl Check for Nothing {
            fn observe(&mut self, _: Observation<'_>) -> RecordVerdict {
                RecordVerdict::Pass
            }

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
                violations: ViolationSettings::default(),
                alert_after: None,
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
        // The failures took long enough for the source to be told to stand by.
        assert_eq!(
            calls,
            ["failed", "failed", "stand by", "published", "commit 3 9"]
        );
    }

    #[tokio::test]
    async fn commits_nothing_when_publishing_cannot_work() {
        let (outcome, calls) = run(vec![Error::Permanent("not allowed".into())]).await;
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(calls, ["failed"]);
    }

    /// A sink that notes its name, and fails with each of the given errors before it works.
    struct Named {
        name: &'static str,
        errors: Vec<Error>,
        calls: Calls,
    }

    impl Output for Named {
        fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            let outcome = self.errors.pop().map_or(Ok(()), Err);
            let what = if outcome.is_ok() { "stored" } else { "failed" };
            note(&self.calls, format!("{} {what}", self.name));
            Box::pin(async { outcome })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn commits_after_every_required_sink_and_tries_again_only_the_one_that_failed() {
        let calls = Calls::default();
        let sink = |name: &'static str, errors| -> (String, Box<dyn Output>) {
            (
                name.to_string(),
                Box::new(Named {
                    name,
                    errors,
                    calls: Arc::clone(&calls),
                }),
            )
        };
        let outputs = vec![
            sink("a", Vec::new()),
            sink("b", vec![Error::Transient("down".into())]),
        ];

        let (outcome, calls) = run_into(outputs, Vec::new(), Arc::clone(&calls)).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(calls, ["a stored", "b failed", "b stored", "commit 3 9"]);
    }

    #[tokio::test]
    async fn commits_when_a_sink_takes_nothing_of_a_passing_window() {
        let taken = Calls::default();
        let output: (String, Box<dyn Output>) = (
            "sinks[0]".into(),
            Box::new(Filtered::new(
                Box::new(Named {
                    name: "filtered",
                    errors: Vec::new(),
                    calls: Arc::clone(&taken),
                }),
                Publish::Failed,
            )),
        );
        let commits = Calls::default();

        let (outcome, calls) = run_into(vec![output], Vec::new(), commits).await;

        // The only results passed, so the sink was not called; the position was committed as
        // usual, since there was nothing it had to store.
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(
            taken.lock().expect("no poisoned lock").clone(),
            Vec::<String>::new()
        );
        assert_eq!(calls, ["commit 3 9"]);
    }

    #[tokio::test]
    async fn commits_nothing_when_one_required_sink_cannot_work() {
        let calls = Calls::default();
        let outputs: Vec<(String, Box<dyn Output>)> = vec![
            (
                "a".into(),
                Box::new(Named {
                    name: "a",
                    errors: Vec::new(),
                    calls: Arc::clone(&calls),
                }),
            ),
            (
                "b".into(),
                Box::new(Named {
                    name: "b",
                    errors: vec![Error::Permanent("not allowed".into())],
                    calls: Arc::clone(&calls),
                }),
            ),
        ];

        let (outcome, calls) = run_into(outputs, Vec::new(), calls).await;

        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(calls, ["a stored", "b failed"]);
    }

    /// Takes the results and never answers.
    struct Hanging;

    impl Output for Hanging {
        fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_wait_for_an_optional_sink() {
        let calls = Calls::default();
        let extras = vec![Extra {
            label: "sinks[1] (hanging)".into(),
            receiver: Receiver::Output(Box::new(Hanging)),
        }];
        let output = Flaky {
            errors: Vec::new(),
            calls: Arc::clone(&calls),
        };

        let (outcome, calls) = tokio::time::timeout(
            Duration::from_secs(10),
            run_into(only(output), extras, calls),
        )
        .await
        .expect("the pipeline is not held up");

        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(calls, ["published", "commit 3 9"]);
    }

    /// Hands over one record in lane 3 for each poll of `script`: `Some(position)` is a record,
    /// `None` takes the lane away. Ends the run after the script.
    struct Stepped {
        script: Vec<Option<u128>>,
        calls: Calls,
        stop: CancellationToken,
    }

    impl Source for Stepped {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                if self.script.is_empty() {
                    self.stop.cancel();
                    return Ok(0);
                }
                match self.script.remove(0) {
                    Some(position) => {
                        assert_eq!(
                            handler.record(Record::new(3, position, Some(b"{}"))),
                            Flow::Continue
                        );
                    }
                    None => handler.revoked(&[3]),
                }
                Ok(1)
            })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            for (lane, position) in positions {
                note(&self.calls, format!("commit {lane} {position}"));
            }
            Box::pin(async { Ok(()) })
        }

        fn stand_by<'a>(
            &'a mut self,
            _: &'a mut (dyn FnMut(&[u32]) + Send),
        ) -> BoxFuture<'a, Error> {
            Box::pin(std::future::pending())
        }
    }

    /// Runs the script through windows of one record.
    async fn step(script: Vec<Option<u128>>) -> Vec<String> {
        let calls = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let output = Flaky {
            errors: Vec::new(),
            calls: Arc::clone(&calls),
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Stepped {
                script,
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            only(output),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            stop,
        );
        runner.run().await.expect("a clean end");
        calls.lock().expect("no poisoned lock").clone()
    }

    /// Refuses every commit with a transient error, until `working` is set.
    struct Refusing {
        working: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Source for Refusing {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            _: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async { Ok(0) })
        }

        fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
            let working = self.working.load(std::sync::atomic::Ordering::Relaxed);
            Box::pin(async move {
                if working {
                    Ok(())
                } else {
                    Err(Error::Transient("no offsets topic".into()))
                }
            })
        }
    }

    #[tokio::test]
    async fn says_retrying_after_commits_failed_in_a_row_and_running_once_one_works() {
        let working = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let health = Health::default();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Refusing {
                working: Arc::clone(&working),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Calls::default(),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            CancellationToken::new(),
        )
        .reporting(health.reporter("p"));
        let mut worker = runner.start().0.remove(0);
        worker.pending.insert(3, 9);

        for expected in [State::Running, State::Running, State::Retrying] {
            worker.commit(true).await.expect("a transient error");
            assert_eq!(health.state("p"), Some(expected));
        }
        working.store(true, std::sync::atomic::Ordering::Relaxed);
        worker.commit(true).await.expect("committed");
        assert_eq!(health.state("p"), Some(State::Running));
    }

    #[tokio::test]
    async fn says_running_again_when_what_could_not_be_committed_is_taken_away() {
        let health = Health::default();
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Refusing {
                working: Arc::default(),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Calls::default(),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            CancellationToken::new(),
        )
        .reporting(health.reporter("p"));
        let mut worker = runner.start().0.remove(0);
        worker.pending.insert(3, 9);
        for _ in 0..3 {
            worker.commit(true).await.expect("a transient error");
        }
        assert_eq!(health.state("p"), Some(State::Retrying));

        worker.processor.revoked(&[3]);
        worker.commit(true).await.expect("nothing left to commit");
        assert_eq!(health.state("p"), Some(State::Running));
    }

    #[tokio::test]
    async fn commits_a_lane_that_was_taken_away_and_given_back_before_the_next_commit() {
        let calls = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Stepped {
                script: Vec::new(),
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Arc::clone(&calls),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            stop,
        );
        let (mut workers, publisher, batches) = runner.start();
        tokio::spawn(publisher.run(batches));
        let mut worker = workers.remove(0);
        worker.pending.insert(3, 9);
        worker.processor.revoked(&[3]);
        let _ = worker.processor.record(Record::new(3, 20, Some(b"{}")));

        worker.deliver().await.expect("delivered");

        let calls = calls.lock().expect("no poisoned lock").clone();
        assert_eq!(calls, ["published", "commit 3 20"]);
    }

    /// A pipeline `p` with a check `nothing` of the field `a`, windows of one record and metrics,
    /// whose workers are driven by hand. The sink fails with `errors` first.
    fn metered(workers: usize, errors: Vec<Error>) -> (PipelineRunner, crate::metrics::Metrics) {
        use crate::{
            config::Publish,
            metrics::{Metrics, Shape},
        };

        let stop = CancellationToken::new();
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let parts = || {
            let targets = vec![TargetSpec {
                field: "a".into(),
                path: "$.a".into(),
                checks: vec![counting::spec()],
            }];
            let source = Box::new(Stepped {
                script: Vec::new(),
                calls: Calls::default(),
                stop: stop.clone(),
            });
            let processor =
                Processor::new("p", "s", limits, targets).expect("a valid configuration");
            (source, processor)
        };
        let metrics = Metrics::default();
        let mut shape = Shape::new("p");
        shape.check("a", "nothing");
        shape.sink("sinks[0]", Publish::All, true);
        let (source, processor) = parts();
        let sink = Flaky {
            errors,
            calls: Calls::default(),
        };
        let mut runner =
            PipelineRunner::new("p".into(), source, only(sink), processor, stop.clone())
                .measured(Some(metrics.meter(shape)));
        for _ in 1..workers {
            let (source, processor) = parts();
            runner = runner.with_worker(source, processor);
        }
        (runner, metrics)
    }

    /// The series that says when results of lane 3 were last stored.
    const LANE_3: &str = r#"dqstream_last_result_timestamp_seconds{pipeline="p",lane="3"}"#;

    #[tokio::test(start_paused = true)]
    async fn counts_a_failed_attempt_and_removes_the_series_when_the_pipeline_is_gone() {
        // The first attempt to publish fails and is tried again.
        let (mut runner, metrics) = metered(1, vec![Error::Transient("busy".into())]);
        let (mut workers, publisher, batches) = runner.start();
        tokio::spawn(publisher.run(batches));
        let mut worker = workers.remove(0);

        let _ = worker.processor.record(Record::new(3, 10, Some(b"{}")));
        worker.deliver().await.expect("delivered");
        let text = metrics.render(0);
        assert!(text.contains(LANE_3), "{text}");
        assert!(text.contains(r#"dqstream_sink_failures_total{pipeline="p",sink="sinks[0]"} 1"#));

        // When the pipeline is gone, so is what described its last windows.
        drop(worker);
        assert!(metrics.render(0).contains(LANE_3));
        drop(runner);
        assert!(!metrics.render(0).contains("lane="));
    }

    #[tokio::test]
    async fn keeps_the_series_of_a_lane_that_moved_to_another_worker() {
        let (mut runner, metrics) = metered(2, Vec::new());
        let (mut workers, publisher, batches) = runner.start();
        tokio::spawn(publisher.run(batches));
        let mut second = workers.remove(1);
        let mut first = workers.remove(0);
        let windows = |count: u32| format!(r#"dqstream_windows_total{{pipeline="p"}} {count}"#);

        let _ = first.processor.record(Record::new(3, 10, Some(b"{}")));
        first.deliver().await.expect("delivered");
        // The lane moves: the second worker stores a window of it before the first hears that
        // it lost the lane.
        let _ = second.processor.record(Record::new(3, 11, Some(b"{}")));
        second.deliver().await.expect("delivered");
        first.processor.revoked(&[3]);
        first.deliver().await.expect("delivered");
        let text = metrics.render(0);
        assert!(text.contains(LANE_3), "{text}");
        assert!(text.contains(&windows(2)), "{text}");

        // Taken away from the worker that has it, the series go and the counters stay.
        second.processor.revoked(&[3]);
        second.deliver().await.expect("delivered");
        let text = metrics.render(0);
        assert!(!text.contains("lane="), "{text}");
        assert!(text.contains(&windows(2)), "{text}");
    }

    /// Hands over, in each poll, the next round of `script` in lane 3: `Some(position)` is a
    /// record, `None` takes the lane away. At the start of each poll it notes the metrics text,
    /// which is as the rounds before left it, and after the script it ends the run.
    struct Watching {
        script: std::collections::VecDeque<Vec<Option<u128>>>,
        metrics: crate::metrics::Metrics,
        seen: Calls,
        stop: CancellationToken,
    }

    impl Source for Watching {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                // What the poll before handed over is delivered and counted by now.
                note(&self.seen, self.metrics.render(0));
                let Some(round) = self.script.pop_front() else {
                    self.stop.cancel();
                    return Ok(0);
                };
                let mut count = 0;
                for event in round {
                    match event {
                        Some(position) => {
                            assert_eq!(
                                handler.record(Record::new(3, position, Some(b"{}"))),
                                Flow::Continue
                            );
                            count += 1;
                        }
                        None => handler.revoked(&[3]),
                    }
                }
                Ok(count)
            })
        }

        fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn keeps_the_series_of_a_lane_that_one_poll_takes_away_and_gives_back() {
        use crate::{
            config::Publish,
            metrics::{Metrics, Shape},
        };

        let seen = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let metrics = Metrics::default();
        let mut shape = Shape::new("p");
        shape.check("a", "nothing");
        shape.sink("sinks[0]", Publish::All, true);
        let script = [
            vec![Some(10)],
            // As Kafka reports a rebalance within one poll: the record that was handed over is
            // lost with the lane, and read again once the lane is back.
            vec![Some(11), None, Some(11)],
            vec![None],
        ];
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Watching {
                script: script.into(),
                metrics: metrics.clone(),
                seen: Arc::clone(&seen),
                stop: stop.clone(),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Calls::default(),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            stop,
        )
        .measured(Some(metrics.meter(shape)));

        runner.run().await.expect("a clean end");

        let seen = seen.lock().expect("no poisoned lock").clone();
        let [before, first, back, gone] = seen.as_slice() else {
            panic!(
                "a poll for each round and one to end the run, not {}",
                seen.len()
            );
        };
        let series = r#"dqstream_last_result_timestamp_seconds{pipeline="p",lane="3"}"#;
        assert!(!before.contains("lane="), "{before}");
        assert!(first.contains(series), "{first}");
        assert!(
            first.contains(r#"dqstream_windows_total{pipeline="p"} 1"#),
            "{first}"
        );
        // Taken away and given back in one poll: the window of before the loss is not counted,
        // the one after it is, and its series are not removed with those of before.
        assert!(back.contains(series), "{back}");
        assert!(
            back.contains(r#"dqstream_windows_total{pipeline="p"} 2"#),
            "{back}"
        );
        // Taken away for good: the series go, the counters stay.
        assert!(!gone.contains("lane="), "{gone}");
        assert!(
            gone.contains(r#"dqstream_windows_total{pipeline="p"} 2"#),
            "{gone}"
        );
    }

    /// Takes this long to save.
    struct Slow(Duration);

    impl StateStore for Slow {
        fn location(&self) -> String {
            "slow".into()
        }

        fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
            Box::pin(async { Ok(None) })
        }

        fn save<'a>(&'a mut self, _: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async {
                tokio::time::sleep(self.0).await;
                Ok(())
            })
        }
    }

    /// Notes that it was told to stand by, and takes `lost` away then.
    struct Standing {
        lost: Vec<u32>,
        calls: Calls,
    }

    impl Source for Standing {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            _: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async { Ok(0) })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            for (lane, position) in positions {
                note(&self.calls, format!("commit {lane} {position}"));
            }
            Box::pin(async { Ok(()) })
        }

        fn stand_by<'a>(
            &'a mut self,
            revoked: &'a mut (dyn FnMut(&[u32]) + Send),
        ) -> BoxFuture<'a, Error> {
            note(&self.calls, "stand by");
            revoked(&self.lost);
            Box::pin(std::future::pending())
        }
    }

    /// A runner whose state takes `slow` to save, with a window of lane 1 that is not complete
    /// and whose records have stopped, as of `quiet`, and results of lanes 3 and 4 to commit.
    fn waiting_to_save(slow: Duration, lost: Vec<u32>, calls: &Calls, quiet: Instant) -> Worker {
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(10),
            idle: Some(Duration::from_secs(100)),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Standing {
                lost,
                calls: Arc::clone(calls),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Calls::default(),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            CancellationToken::new(),
        )
        .keeping(Box::new(Slow(slow)));
        let mut worker = runner.start().0.remove(0);
        let _ = worker.processor.record(Record::new(1, 0, Some(b"{}")));
        // The first look finds a new record, the second one starts the clock.
        worker.processor.close_idle(quiet);
        worker.processor.close_idle(quiet);
        worker.pending.extend([(3, 9), (4, 9)]);
        worker
    }

    #[tokio::test(start_paused = true)]
    async fn stands_by_while_the_state_is_saved_and_drops_what_is_taken_away() {
        let calls = Calls::default();
        let mut worker = waiting_to_save(Duration::from_secs(600), vec![3], &calls, Instant::now());

        worker.commit(true).await.expect("committed");

        let calls = calls.lock().expect("no poisoned lock").clone();
        assert_eq!(calls, ["stand by", "commit 4 9"]);
    }

    #[tokio::test]
    async fn does_not_count_the_time_of_a_save_as_quiet() {
        let quiet = Instant::now();
        // Real time: the idle clocks do not follow the paused one.
        let mut worker = waiting_to_save(
            STAND_BY_AFTER + Duration::from_millis(100),
            Vec::new(),
            &Calls::default(),
            quiet,
        );

        worker.commit(true).await.expect("committed");
        worker
            .processor
            .close_idle(quiet + Duration::from_secs(101));

        assert_eq!(worker.processor.take_closed().len(), 0);
    }

    #[tokio::test]
    async fn commits_the_windows_of_a_short_time_together() {
        let calls = step(vec![Some(0), Some(1), Some(2), Some(3)]).await;
        assert_eq!(
            calls,
            [
                "published",
                "commit 3 0",
                "published",
                "published",
                "published",
                "commit 3 3"
            ]
        );
    }

    #[tokio::test]
    async fn does_not_commit_a_lane_that_was_taken_away_while_it_waited() {
        let calls = step(vec![Some(0), Some(1), None]).await;
        assert_eq!(calls, ["published", "commit 3 0", "published"]);
    }

    #[tokio::test]
    async fn does_not_disturb_the_source_over_a_short_failure() {
        let (_, calls) = run(vec![Error::Transient("down".into())]).await;
        assert_eq!(calls, ["failed", "published", "commit 3 9"]);
    }

    /// Hands over one record of each of the given lanes, then ends the run. While it stands by,
    /// some of the lanes are taken away.
    struct Losing {
        lanes: Vec<u32>,
        lost: Vec<u32>,
        calls: Calls,
        stop: CancellationToken,
    }

    impl Source for Losing {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                let count = self.lanes.len();
                if count == 0 {
                    self.stop.cancel();
                }
                for lane in self.lanes.drain(..) {
                    assert_eq!(
                        handler.record(Record::new(lane, 0, Some(b"{}"))),
                        Flow::Continue
                    );
                }
                Ok(count)
            })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            // One note for the whole call, to show that the lanes come together.
            let pairs: Vec<String> = positions
                .iter()
                .map(|(lane, position)| format!("{lane} {position}"))
                .collect();
            note(&self.calls, format!("commit {}", pairs.join(", ")));
            Box::pin(async { Ok(()) })
        }

        fn stand_by<'a>(
            &'a mut self,
            revoked: &'a mut (dyn FnMut(&[u32]) + Send),
        ) -> BoxFuture<'a, Error> {
            revoked(&self.lost);
            Box::pin(std::future::pending())
        }
    }

    /// Fails twice, so that the source stands by, and keeps the lanes of what it is given.
    struct Lanes {
        failures: u32,
        calls: Calls,
    }

    impl Output for Lanes {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            let lanes: Vec<u32> = results.iter().map(|result| result.window.lane).collect();
            note(&self.calls, format!("publish {lanes:?}"));
            let fails = self.failures > 0;
            self.failures = self.failures.saturating_sub(1);
            Box::pin(async move {
                if fails {
                    Err(Error::Transient("down".into()))
                } else {
                    Ok(())
                }
            })
        }
    }

    /// Completes a window of one record in lanes 3 and 4, and takes `lost` away while the
    /// results cannot be published.
    async fn lose(lost: Vec<u32>) -> Vec<String> {
        lose_into(lost, Vec::new()).await
    }

    /// Like [`lose`], with optional sinks and notifiers.
    async fn lose_into(lost: Vec<u32>, extras: Vec<Extra>) -> Vec<String> {
        let calls = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(1),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Losing {
                lanes: vec![3, 4],
                lost,
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            only(Lanes {
                failures: 2,
                calls: Arc::clone(&calls),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            stop,
        )
        .also_feeding(extras);
        runner.run().await.expect("a clean end");
        calls.lock().expect("no poisoned lock").clone()
    }

    #[tokio::test(start_paused = true)]
    async fn gives_an_optional_sink_nothing_of_a_lane_that_was_taken_away() {
        let calls = Calls::default();
        let extras = vec![Extra {
            label: "sinks[1] (noting)".into(),
            receiver: Receiver::Output(Box::new(Lanes {
                failures: 0,
                calls: Arc::clone(&calls),
            })),
        }];

        let required = lose_into(vec![3], extras).await;

        // Lane 3 is lost while the required sink fails; what is left is lane 4.
        assert_eq!(required.last().map(String::as_str), Some("commit 4 0"));
        let extra = calls.lock().expect("no poisoned lock").clone();
        assert_eq!(extra, ["publish [4]"]);
    }

    #[tokio::test(start_paused = true)]
    async fn commits_the_lanes_of_a_round_in_one_call() {
        assert_eq!(
            lose(vec![]).await,
            [
                "publish [3, 4]",
                "publish [3, 4]",
                "publish [3, 4]",
                "commit 3 0, 4 0"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn neither_publishes_nor_commits_what_was_taken_away_meanwhile() {
        // The second attempt starts before the source stands by, the third one after it.
        assert_eq!(
            lose(vec![3]).await,
            [
                "publish [3, 4]",
                "publish [3, 4]",
                "publish [4]",
                "commit 4 0"
            ]
        );
        assert_eq!(lose(vec![3, 4]).await, ["publish [3, 4]", "publish [3, 4]"]);
    }

    /// What a source does at its next poll.
    enum Step {
        /// Hands over the records at these positions of lane 0.
        Read(std::ops::Range<u128>),
        /// Loses lane 0.
        Lose,
    }

    /// Follows its steps, then ends the run.
    struct Scripted {
        steps: std::collections::VecDeque<Step>,
        commit_error: Option<Error>,
        calls: Calls,
        stop: CancellationToken,
    }

    impl Source for Scripted {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                match self.steps.pop_front() {
                    Some(Step::Read(positions)) => {
                        for position in positions.clone() {
                            assert_eq!(
                                handler.record(Record::new(0, position, Some(b"{}"))),
                                Flow::Continue
                            );
                        }
                        Ok(positions.count())
                    }
                    Some(Step::Lose) => {
                        handler.revoked(&[0]);
                        Ok(0)
                    }
                    None => {
                        self.stop.cancel();
                        Ok(0)
                    }
                }
            })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            for (lane, position) in positions {
                note(&self.calls, format!("commit {lane} {position}"));
            }
            let outcome = match &self.commit_error {
                Some(_) => Err(Error::Transient("no broker".into())),
                None => Ok(()),
            };
            Box::pin(async { outcome })
        }
    }

    /// Notes the first position, the failing windows in a row and whether it alerts, of every
    /// result.
    struct Noted(Calls);

    impl Output for Noted {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            for result in results {
                let alert = result.alert.expect("a counted check");
                note(
                    &self.0,
                    format!(
                        "window {}: {} {}",
                        result.window.first_position, alert.consecutive_failures, alert.firing
                    ),
                );
            }
            Box::pin(async { Ok(()) })
        }
    }

    /// A state that survives the runner, and fails to be saved with each of the given errors.
    #[derive(Clone, Default)]
    struct Memory {
        saved: Arc<Mutex<Option<Snapshot>>>,
        errors: Arc<Mutex<Vec<Error>>>,
        calls: Calls,
    }

    impl StateStore for Memory {
        fn location(&self) -> String {
            "state in memory".into()
        }

        fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
            let saved = self.saved.lock().expect("no poisoned lock").clone();
            Box::pin(async { Ok(saved) })
        }

        fn save<'a>(&'a mut self, snapshot: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>> {
            let error = self.errors.lock().expect("no poisoned lock").pop();
            Box::pin(async move {
                if let Some(error) = error {
                    note(&self.calls, "not saved");
                    return Err(error);
                }
                note(&self.calls, "saved");
                *self.saved.lock().expect("no poisoned lock") = Some(snapshot.clone());
                Ok(())
            })
        }
    }

    /// Runs a pipeline named `name` whose check always fails, on windows of two records, and
    /// alerts after three.
    async fn alerting(
        name: &str,
        state: &Memory,
        commit_error: Option<Error>,
        steps: Vec<Step>,
    ) -> (Result<(), Error>, Vec<String>) {
        let calls = Calls::clone(&state.calls);
        calls.lock().expect("no poisoned lock").clear();
        let stop = CancellationToken::new();
        let mut check = failing::spec();
        check.alert_after = std::num::NonZeroU32::new(3);
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![check],
        }];
        let limits = WindowLimits {
            records: Some(2),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            name.into(),
            Box::new(Scripted {
                steps: steps.into(),
                commit_error,
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            only(Noted(Arc::clone(&calls))),
            Processor::new(name, "s", limits, targets).expect("a valid configuration"),
            stop,
        )
        .keeping(Box::new(state.clone()));
        let outcome = runner.run().await;
        let calls = calls.lock().expect("no poisoned lock").clone();
        (outcome, calls)
    }

    mod failing {
        use dqstream_processor::{CheckSpec, ViolationSettings};
        use dqstream_sdk::{Check, Observation, Outcome, RecordVerdict, Severity, Status};

        struct Always;

        impl Check for Always {
            fn observe(&mut self, _: Observation<'_>) -> RecordVerdict {
                RecordVerdict::Pass
            }

            fn finish(&mut self) -> Outcome {
                Outcome {
                    status: Status::Failed,
                    severity: Severity::Warning,
                    observed: None,
                    threshold: None,
                    message: String::new(),
                    details: serde_json::Map::new(),
                }
            }
        }

        pub(super) fn spec() -> CheckSpec {
            CheckSpec {
                name: "always".into(),
                kind: "always".into(),
                violations: ViolationSettings::default(),
                alert_after: None,
                build: Box::new(|| Ok(Box::new(Always))),
            }
        }
    }

    #[tokio::test]
    async fn saves_the_count_between_publishing_and_committing_and_goes_on_with_it() {
        let state = Memory::default();
        let (outcome, calls) =
            alerting("p", &state, None, vec![Step::Read(0..2), Step::Read(2..4)]).await;
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(
            calls,
            [
                "window 0: 1 false",
                "saved",
                "commit 0 1",
                "window 2: 2 false",
                "saved",
                "commit 0 3",
            ]
        );

        let (_, calls) = alerting("p", &state, None, vec![Step::Read(4..6)]).await;
        assert_eq!(calls, ["window 4: 3 true", "saved", "commit 0 5"]);
    }

    #[tokio::test]
    async fn does_not_count_twice_what_is_published_again() {
        let state = Memory::default();
        let down = Some(Error::Transient("down".into()));
        let steps = vec![Step::Read(0..2), Step::Read(2..4)];
        let (_, first) = alerting("p", &state, down, steps).await;

        // Nothing was committed, so a restart reads everything again, and one window more.
        let (_, again) = alerting("p", &state, None, vec![Step::Read(0..6)]).await;

        let windows = |calls: &[String]| -> Vec<String> {
            calls
                .iter()
                .filter(|call| call.starts_with("window"))
                .cloned()
                .collect()
        };
        assert_eq!(
            windows(&again),
            ["window 0: 1 false", "window 2: 2 false", "window 4: 3 true"]
        );
        assert_eq!(windows(&first), windows(&again)[..2]);
    }

    #[tokio::test]
    async fn does_not_count_twice_what_a_taken_away_lane_reads_again() {
        let state = Memory::default();
        let steps = vec![
            Step::Read(0..2),
            Step::Read(2..4),
            Step::Lose,
            // The commit of the second window is taken not to have happened.
            Step::Read(2..6),
        ];
        let (_, calls) = alerting("p", &state, None, steps).await;
        let windows: Vec<_> = calls.iter().filter(|c| c.starts_with("window")).collect();
        assert_eq!(
            windows,
            [
                "window 0: 1 false",
                "window 2: 2 false",
                "window 2: 2 false",
                "window 4: 3 true",
            ]
        );
    }

    #[tokio::test]
    async fn counts_from_zero_where_reading_does_not_resume_behind_a_counted_window() {
        let windows = |calls: Vec<String>| -> Vec<String> {
            calls
                .into_iter()
                .filter(|call| call.starts_with("window"))
                .collect()
        };
        // The lane goes away after two windows and comes back further on.
        let state = Memory::default();
        let steps = vec![
            Step::Read(0..2),
            Step::Read(2..4),
            Step::Lose,
            Step::Read(10..12),
        ];
        let (_, calls) = alerting("p", &state, None, steps).await;
        assert_eq!(
            windows(calls),
            [
                "window 0: 1 false",
                "window 2: 2 false",
                "window 10: 1 false"
            ]
        );

        // So does a restart after somebody moved the position on.
        let (_, calls) = alerting("p", &state, None, vec![Step::Read(20..22)]).await;
        assert_eq!(windows(calls), ["window 20: 1 false"]);
        let (_, calls) = alerting("p", &state, None, vec![Step::Read(22..24)]).await;
        assert_eq!(windows(calls), ["window 22: 2 false"]);
    }

    #[tokio::test(start_paused = true)]
    async fn commits_nothing_before_the_state_is_saved() {
        let state = Memory::default();
        state.errors.lock().expect("no poisoned lock").extend([
            Error::Transient("disk full".into()),
            Error::Transient("disk full".into()),
        ]);
        let (outcome, calls) = alerting("p", &state, None, vec![Step::Read(0..2)]).await;
        assert!(outcome.is_ok(), "{outcome:?}");
        // The results are published once, however long saving takes.
        assert_eq!(
            calls,
            [
                "window 0: 1 false",
                "not saved",
                "not saved",
                "saved",
                "commit 0 1",
            ]
        );

        state
            .errors
            .lock()
            .expect("no poisoned lock")
            .push(Error::Permanent("not allowed".into()));
        let (outcome, calls) = alerting("p", &state, None, vec![Step::Read(2..4)]).await;
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(calls, ["window 2: 2 false", "not saved"]);
    }

    #[tokio::test]
    async fn refuses_the_state_of_another_pipeline_before_reading_anything() {
        let state = Memory::default();
        let _ = alerting("p", &state, None, vec![Step::Read(0..2)]).await;

        let (outcome, calls) = alerting("q", &state, None, vec![Step::Read(0..2)]).await;

        assert!(
            matches!(&outcome, Err(Error::Permanent(e))
                if e.contains("state in memory") && e.contains("pipeline 'p'")),
            "{outcome:?}"
        );
        assert_eq!(calls, [""; 0]);
    }

    /// Fails to read with each of the given errors, then ends the run.
    struct Unreadable {
        errors: Vec<Error>,
        calls: Calls,
        stop: CancellationToken,
    }

    impl Source for Unreadable {
        fn stream(&self) -> &'static str {
            "s"
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            _: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                note(&self.calls, "poll");
                if let Some(error) = self.errors.pop() {
                    Err(error)
                } else {
                    self.stop.cancel();
                    Ok(0)
                }
            })
        }

        fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    async fn read(errors: Vec<Error>) -> (Result<(), Error>, usize, Duration) {
        let calls = Calls::default();
        let stop = CancellationToken::new();
        let targets = vec![TargetSpec {
            field: "a".into(),
            path: "$.a".into(),
            checks: vec![counting::spec()],
        }];
        let limits = WindowLimits {
            records: Some(2),
            ..WindowLimits::default()
        };
        let mut runner = PipelineRunner::new(
            "p".into(),
            Box::new(Unreadable {
                errors,
                calls: Arc::clone(&calls),
                stop: stop.clone(),
            }),
            only(Flaky {
                errors: Vec::new(),
                calls: Arc::clone(&calls),
            }),
            Processor::new("p", "s", limits, targets).expect("a valid configuration"),
            stop,
        );
        let started = Instant::now();
        let outcome = runner.run().await;
        let polls = calls.lock().expect("no poisoned lock").len();
        (outcome, polls, started.elapsed())
    }

    #[tokio::test]
    async fn reads_again_after_a_passing_error_waiting_longer_each_time() {
        let errors = vec![
            Error::Transient("down".into()),
            Error::Transient("down".into()),
        ];
        let (outcome, polls, took) = read(errors).await;
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(polls, 3);
        assert!(took >= Duration::from_millis(1500), "{took:?}");
    }

    #[tokio::test]
    async fn stops_at_a_permanent_read_error() {
        let (outcome, polls, _) = read(vec![Error::Permanent("not allowed".into())]).await;
        assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        assert_eq!(polls, 1);
    }

    /// Pipelines with several workers.
    mod several {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        use tokio::sync::watch;

        use super::*;

        /// What a source does once it has handed over its records.
        #[derive(Clone, Copy)]
        enum Then {
            /// Has no more.
            Wait,
            /// Fails for good, once the sink has stored so many results.
            FailAfter(usize),
            /// Panics, once the sink has stored so many results.
            PanicAfter(usize),
            /// Cannot be read for now.
            Retry,
        }

        /// Hands over two records of one lane.
        struct Share {
            lane: u32,
            next: u128,
            then: Then,
            stored: watch::Receiver<usize>,
            calls: Calls,
        }

        impl Source for Share {
            fn stream(&self) -> &'static str {
                "s"
            }

            fn poll<'a>(
                &'a mut self,
                _: usize,
                handler: &'a mut dyn RecordHandler,
            ) -> BoxFuture<'a, Result<usize, Error>> {
                Box::pin(async move {
                    if self.next < 2 {
                        let _ = handler.record(Record::new(self.lane, self.next, Some(b"{}")));
                        self.next += 1;
                        return Ok(1);
                    }
                    let mut stored = self.stored.clone();
                    match self.then {
                        Then::Wait => std::future::pending().await,
                        Then::FailAfter(count) => {
                            let _ = stored.wait_for(|stored| *stored >= count).await;
                            Err(Error::Permanent("no such stream".into()))
                        }
                        Then::PanicAfter(count) => {
                            let _ = stored.wait_for(|stored| *stored >= count).await;
                            panic!("on purpose");
                        }
                        Then::Retry => Err(Error::Transient("not now".into())),
                    }
                })
            }

            fn commit<'a>(
                &'a mut self,
                positions: &'a [(u32, u128)],
            ) -> BoxFuture<'a, Result<(), Error>> {
                for (lane, position) in positions {
                    note(&self.calls, format!("commit {lane} {position}"));
                }
                Box::pin(async { Ok(()) })
            }
        }

        /// Counts what it stores, or fails for good.
        struct Counting {
            broken: bool,
            stored: watch::Sender<usize>,
        }

        impl Output for Counting {
            fn publish<'a>(
                &'a mut self,
                results: &'a [CheckResult],
            ) -> BoxFuture<'a, Result<(), Error>> {
                Box::pin(async move {
                    if self.broken {
                        return Err(Error::Permanent("no such sink".into()));
                    }
                    self.stored.send_modify(|stored| *stored += results.len());
                    Ok(())
                })
            }
        }

        /// A pipeline with a window for each record and a worker for each of `then`, what they
        /// commit, and how many results are stored.
        fn pipeline(
            then: &[Then],
            broken: bool,
            stop: &CancellationToken,
        ) -> (PipelineRunner, Calls, watch::Receiver<usize>) {
            let calls = Calls::default();
            let (sender, stored) = watch::channel(0);
            let mut workers = (0..).zip(then).map(|(lane, then)| {
                let limits = WindowLimits {
                    records: Some(1),
                    ..WindowLimits::default()
                };
                let mut check = failing::spec();
                check.alert_after = std::num::NonZeroU32::new(3);
                let targets = vec![TargetSpec {
                    field: "a".into(),
                    path: "$.a".into(),
                    checks: vec![check],
                }];
                let source: Box<dyn Source> = Box::new(Share {
                    lane,
                    next: 0,
                    then: *then,
                    stored: stored.clone(),
                    calls: Arc::clone(&calls),
                });
                let processor = Processor::new("p", "s", limits, targets);
                (source, processor.expect("a valid configuration"))
            });
            let (source, processor) = workers.next().expect("a worker");
            let sink = Counting {
                broken,
                stored: sender,
            };
            let runner =
                PipelineRunner::new("p".into(), source, only(sink), processor, stop.clone());
            let runner = workers.fold(runner, |runner, (source, processor)| {
                runner.with_worker(source, processor)
            });
            (runner, calls, stored)
        }

        /// The last position committed of each lane.
        fn committed(calls: &Calls) -> BTreeMap<String, String> {
            let calls = calls.lock().expect("no poisoned lock");
            calls
                .iter()
                .filter_map(|call| call.strip_prefix("commit ")?.split_once(' '))
                .map(|(lane, position)| (lane.to_string(), position.to_string()))
                .collect()
        }

        /// The same, as expected.
        fn lanes(positions: &[(&str, &str)]) -> BTreeMap<String, String> {
            positions
                .iter()
                .map(|(lane, position)| ((*lane).to_string(), (*position).to_string()))
                .collect()
        }

        /// Waits for `run`, and fails instead of hanging.
        async fn in_time<T>(run: impl Future<Output = T>) -> T {
            tokio::time::timeout(Duration::from_secs(60), run)
                .await
                .expect("an end in time")
        }

        #[test]
        fn lanes_of_all_workers_are_held_against_the_budget_once() {
            let lanes = crate::pipeline::Lanes {
                read: AtomicUsize::new(0),
                fits: Some(4),
                warned: AtomicBool::new(false),
            };
            assert_eq!(lanes.changed(0, 3), None);
            assert_eq!(lanes.changed(0, 1), None);
            // Two lanes move from the first worker to the second.
            assert_eq!(lanes.changed(3, 1), None);
            assert_eq!(lanes.changed(1, 3), None);
            assert_eq!(lanes.changed(3, 3), None);
            assert_eq!(lanes.changed(1, 2), Some((5, 4)));
            assert_eq!(lanes.changed(2, 3), None, "said once");
        }

        #[tokio::test]
        async fn each_worker_commits_what_the_shared_sink_has_stored() {
            let stop = CancellationToken::new();
            let (mut runner, calls, mut stored) = pipeline(&[Then::Wait; 3], false, &stop);
            let stopping = async {
                let _ = stored.wait_for(|stored| *stored == 6).await;
                stop.cancel();
            };
            let both = async { tokio::join!(runner.run(), stopping) };
            let (outcome, ()) = in_time(both).await;
            outcome.expect("a clean end");
            assert_eq!(*stored.borrow(), 6);
            assert_eq!(
                committed(&calls),
                lanes(&[("0", "1"), ("1", "1"), ("2", "1")])
            );
        }

        #[tokio::test]
        async fn the_state_that_any_worker_saves_has_the_counts_of_all() {
            let stop = CancellationToken::new();
            let (runner, _, mut stored) = pipeline(&[Then::Wait; 3], false, &stop);
            let state = Memory::default();
            let mut runner = runner.keeping(Box::new(state.clone()));
            let stopping = async {
                let _ = stored.wait_for(|stored| *stored == 6).await;
                stop.cancel();
            };
            let both = async { tokio::join!(runner.run(), stopping) };
            let (outcome, ()) = in_time(both).await;
            outcome.expect("a clean end");

            let saved = state.saved.lock().expect("no poisoned lock").clone();
            let counts: Vec<_> = saved
                .expect("a saved state")
                .alerts
                .into_iter()
                .map(|counter| (counter.lane, counter.windows.last().copied()))
                .collect();
            let twice = Some((1, 2));
            assert_eq!(counts, [(0, twice), (1, twice), (2, twice)]);
        }

        /// Never saves anything, and stops the run at the first attempt.
        struct Full(Arc<Mutex<u32>>, CancellationToken);

        impl StateStore for Full {
            fn location(&self) -> String {
                "a full disk".into()
            }

            fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
                Box::pin(async { Ok(None) })
            }

            fn save<'a>(&'a mut self, _: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>> {
                *self.0.lock().expect("no poisoned lock") += 1;
                self.1.cancel();
                Box::pin(async { Err(Error::Transient("no space".into())) })
            }
        }

        #[tokio::test]
        async fn stopping_waits_for_one_failed_save_and_commits_nothing() {
            let stop = CancellationToken::new();
            let (runner, calls, _) = pipeline(&[Then::Wait; 3], false, &stop);
            let saves = Arc::default();
            let mut runner = runner.keeping(Box::new(Full(Arc::clone(&saves), stop)));
            in_time(runner.run()).await.expect("a clean end");
            assert_eq!(*saves.lock().expect("no poisoned lock"), 1);
            assert_eq!(committed(&calls), lanes(&[]));
        }

        #[tokio::test]
        async fn a_worker_that_fails_or_panics_stops_the_others_which_commit_first() {
            for (then, expected) in [
                (Then::FailAfter(4), "no such stream"),
                (Then::PanicAfter(4), "panicked"),
            ] {
                let stop = CancellationToken::new();
                let (mut runner, calls, _) = pipeline(&[then, Then::Wait], false, &stop);
                let outcome = in_time(runner.run()).await;
                let error = outcome.expect_err("a failure").to_string();
                assert!(error.contains(expected), "{error}");
                // Its second window is published, but it does not get to commit it.
                assert_eq!(committed(&calls), lanes(&[("0", "0"), ("1", "1")]));
                assert!(!stop.is_cancelled(), "other pipelines go on");
            }
        }

        #[tokio::test]
        async fn a_sink_that_fails_for_good_stops_every_worker_and_nothing_is_committed() {
            let stop = CancellationToken::new();
            let (mut runner, calls, _) = pipeline(&[Then::Wait; 3], true, &stop);
            let outcome = in_time(runner.run()).await;
            let error = outcome.expect_err("a failure").to_string();
            assert!(error.contains("no such sink"), "{error}");
            assert_eq!(committed(&calls), lanes(&[]));
        }

        #[tokio::test(start_paused = true)]
        async fn a_pipeline_is_retrying_while_one_of_its_workers_is() {
            let health = Health::default();
            let stop = CancellationToken::new();
            let (runner, _, mut stored) = pipeline(&[Then::Retry, Then::Wait], false, &stop);
            let mut runner = runner.reporting(health.reporter("p"));
            let watching = async {
                let _ = stored.wait_for(|stored| *stored == 4).await;
                while health.state("p") != Some(State::Retrying) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                stop.cancel();
            };
            let both = async { tokio::join!(runner.run(), watching) };
            let (outcome, ()) = in_time(both).await;
            outcome.expect("a clean end");
            drop(runner);
            assert_eq!(health.state("p"), Some(State::Stopped));
        }
    }
}
