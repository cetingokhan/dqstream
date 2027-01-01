// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Property: lanes that move between the workers of a pipeline change nothing but what is published
//! twice. The source is a broker in memory that gives lanes to workers and takes them away at any
//! time, and the sink fails now and then.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry},
    num::NonZeroU32,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use dqstream_processor::{CheckSpec, Processor, TargetSpec, ViolationSettings, WindowLimits};
use dqstream_sdk::{
    BoxFuture, Check, CheckResult, Error, Flow, Observation, Outcome, Output, Record,
    RecordHandler, RecordVerdict, Severity, Source, Status, Value,
};
use proptest::{collection::vec, prelude::*};
use tokio_util::sync::CancellationToken;

use crate::{
    pipeline::PipelineRunner,
    state::{Snapshot, StateStore},
};

/// Fails for a window in which the field is missing once.
#[derive(Default)]
struct Strict(bool);

impl Check for Strict {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        self.0 |= observation.value == Value::Missing;
        RecordVerdict::Pass
    }

    fn finish(&mut self) -> Outcome {
        Outcome {
            status: if std::mem::take(&mut self.0) {
                Status::Failed
            } else {
                Status::Passed
            },
            severity: Severity::Warning,
            observed: None,
            threshold: None,
            message: String::new(),
            details: serde_json::Map::new(),
        }
    }
}

/// A lane goes to a worker.
#[derive(Debug, Clone, Copy)]
struct Move {
    lane: usize,
    to: usize,
    /// After this many polls since the move before it.
    after: u32,
}

/// What happens in a run.
#[derive(Debug, Clone)]
struct Plan {
    workers: usize,
    /// For each lane, whether each of its records has the field.
    lanes: Vec<Vec<bool>>,
    /// Records of a window.
    size: u64,
    /// Most that a window spans, in records, which are a second apart.
    span: Option<u64>,
    moves: Vec<Move>,
    /// Records of each poll, over and over.
    polls: Vec<usize>,
    /// Whether each publish works, over and over; after these, all do.
    publishes: Vec<bool>,
    /// The same for saving the state.
    saves: Vec<bool>,
    /// For each poll, over and over and with a `false` at the end, whether a worker that lost a lane
    /// does not hear of it yet, and goes on with what it had fetched.
    late: Vec<bool>,
}

fn plans() -> impl Strategy<Value = Plan> {
    let lanes = vec(vec(prop::bool::weighted(0.6), 0..40), 1..5);
    (1..5_usize, lanes).prop_flat_map(|(workers, lanes)| {
        let moves = (0..lanes.len(), 0..workers, 0..6_u32).prop_map(|(lane, to, after)| Move {
            lane,
            to,
            after,
        });
        (
            1..5_u64,
            prop::option::of(1..5_u64),
            vec(moves, 0..12),
            vec(1..8_usize, 1..5),
            vec(prop::bool::weighted(0.7), 0..12),
            vec(prop::bool::weighted(0.7), 0..12),
            vec(prop::bool::weighted(0.3), 0..4),
        )
            .prop_map(
                move |(size, span, moves, polls, publishes, saves, late)| Plan {
                    workers,
                    lanes: lanes.clone(),
                    size,
                    span,
                    moves,
                    polls,
                    publishes,
                    saves,
                    late,
                },
            )
    })
}

/// The broker and what the sink has stored.
struct Broker {
    plan: Plan,
    moves: VecDeque<Move>,
    /// Polls since the last move.
    polls: u32,
    /// Who has each lane.
    owners: Vec<usize>,
    /// Who was not told yet that it lost a lane.
    untold: BTreeSet<(usize, usize)>,
    /// The next record of each lane to commit.
    committed: Vec<u128>,
    /// What `committed` comes to when all windows of the lanes are.
    ends: Vec<u128>,
    /// Every result, in the order they were stored.
    stored: Vec<CheckResult>,
    stop: CancellationToken,
}

type Shared = Arc<Mutex<Broker>>;

fn lock(broker: &Shared) -> MutexGuard<'_, Broker> {
    broker.lock().expect("no poisoned lock")
}

impl Broker {
    /// Counts a poll, and moves a lane if it is time.
    fn polled(&mut self) {
        self.polls += 1;
        while let Some(&Move { lane, to, after }) = self.moves.front() {
            if self.polls <= after {
                return;
            }
            self.polls = 0;
            self.moves.pop_front();
            let from = std::mem::replace(&mut self.owners[lane], to);
            if from != to {
                self.untold.insert((from, lane));
            }
        }
    }
}

/// A worker's member of the group.
struct Member {
    number: usize,
    /// The next record of each lane it knows to have.
    next: BTreeMap<usize, u128>,
    polls: usize,
    broker: Shared,
    state: Memory,
}

impl Member {
    /// Whether the next poll does not say yet which lanes are lost.
    fn late(&self, plan: &Plan) -> bool {
        plan.late.get(self.polls % (plan.late.len() + 1)) == Some(&true)
    }
}

impl Source for Member {
    fn stream(&self) -> &'static str {
        "s"
    }

    fn poll<'a>(
        &'a mut self,
        _: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            // Time passes, so that some of the positions are committed between two moves.
            tokio::time::sleep(Duration::from_millis(120)).await;
            let mut broker = lock(&self.broker);
            broker.polled();
            if broker.moves.is_empty() && broker.committed == broker.ends {
                broker.stop.cancel();
            }
            let late = self.late(&broker.plan);
            let lost: Vec<u32> = (0_u32..)
                .zip(0..broker.owners.len())
                .filter(|&(_, lane)| !late && broker.untold.remove(&(self.number, lane)))
                .map(|(lane, _)| lane)
                .collect();
            if !lost.is_empty() {
                handler.revoked(&lost);
                self.next
                    .retain(|&lane, _| !lost.iter().any(|&l| l as usize == lane));
            }
            let most = broker.plan.polls[self.polls % broker.plan.polls.len()];
            self.polls += 1;
            let mut count = 0;
            for lane in 0..broker.owners.len() {
                let untold = broker.untold.contains(&(self.number, lane));
                let next = match self.next.entry(lane) {
                    Entry::Occupied(next) => next.into_mut(),
                    Entry::Vacant(next) if broker.owners[lane] == self.number && !untold => {
                        next.insert(broker.committed[lane])
                    }
                    Entry::Vacant(_) => continue,
                };
                for &there in broker.plan.lanes[lane]
                    .iter()
                    .skip(usize::try_from(*next).expect("small"))
                    .take(most)
                {
                    let payload: &[u8] = if there { br#"{"a":1}"# } else { b"{}" };
                    let mut record =
                        Record::new(u32::try_from(lane).expect("small"), *next, Some(payload));
                    record.timestamp_ms = Some(i64::try_from(*next).expect("small") * 1000);
                    assert_eq!(handler.record(record), Flow::Continue);
                    *next += 1;
                    count += 1;
                }
            }
            Ok(count)
        })
    }

    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        let mut broker = lock(&self.broker);
        // Like Kafka, which refuses the whole request of a member that does not know of a loss. One
        // that knows leaves the lane out, and says so before it hands over more of it.
        let lost = |&(lane, _): &(u32, u128)| broker.untold.contains(&(self.number, lane as usize));
        if self.late(&broker.plan) && positions.iter().any(lost) {
            return Box::pin(async { Err(Error::Transient("not your lane".into())) });
        }
        for &(number, position) in positions {
            let lane = number as usize;
            assert!(
                self.next.contains_key(&lane),
                "commits lane {lane}, which it knows to be taken away"
            );
            let stored = broker.stored.iter().any(|result| {
                result.window.lane == number && result.window.last_position == position
            });
            assert!(
                stored,
                "commits {position} of lane {lane} before its results are stored"
            );
            // The broker takes it from the owner only.
            if broker.owners[lane] == self.number && !broker.untold.contains(&(self.number, lane)) {
                let saved = self.state.saved.lock().expect("no poisoned lock");
                let counters = saved.as_ref().map_or(&[][..], |saved| &saved.alerts);
                assert!(
                    counters.iter().any(|counter| counter.lane == number
                        && counter.windows.iter().any(|&(end, _)| end == position)),
                    "commits {position} of lane {lane} before its count is saved"
                );
                broker.committed[lane] = position + 1;
            }
        }
        Box::pin(async { Ok(()) })
    }

    fn stand_by<'a>(
        &'a mut self,
        revoked: &'a mut (dyn FnMut(&[u32]) + Send),
    ) -> BoxFuture<'a, Error> {
        let lost: Vec<usize> = {
            let mut broker = lock(&self.broker);
            broker.polled();
            (0..broker.owners.len())
                .filter(|&lane| broker.untold.remove(&(self.number, lane)))
                .collect()
        };
        for lane in lost {
            revoked(&[u32::try_from(lane).expect("small")]);
            self.next.remove(&lane);
        }
        Box::pin(std::future::pending())
    }
}

/// Keeps the results with the broker, and fails as planned.
struct Sink {
    publishes: VecDeque<bool>,
    broker: Shared,
}

impl Output for Sink {
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if !self.publishes.pop_front().unwrap_or(true) {
                return Err(Error::Transient("not now".into()));
            }
            lock(&self.broker).stored.extend_from_slice(results);
            Ok(())
        })
    }
}

/// Takes a while to save, so that workers wait for each other, and fails as planned.
#[derive(Clone, Default)]
struct Memory {
    saves: VecDeque<bool>,
    saved: Arc<Mutex<Option<Snapshot>>>,
}

impl StateStore for Memory {
    fn location(&self) -> String {
        "state in memory".into()
    }

    fn load(&mut self) -> BoxFuture<'_, Result<Option<Snapshot>, Error>> {
        Box::pin(async { Ok(None) })
    }

    fn save<'a>(&'a mut self, snapshot: &'a Snapshot) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            if !self.saves.pop_front().unwrap_or(true) {
                return Err(Error::Transient("not now".into()));
            }
            *self.saved.lock().expect("no poisoned lock") = Some(snapshot.clone());
            Ok(())
        })
    }
}

fn processor(plan: &Plan) -> Processor {
    let limits = WindowLimits {
        records: Some(plan.size),
        duration: plan.span.map(Duration::from_secs),
        ..WindowLimits::default()
    };
    let targets = vec![TargetSpec {
        field: "a".into(),
        path: "$.a".into(),
        checks: vec![CheckSpec {
            name: "strict".into(),
            kind: "strict".into(),
            violations: ViolationSettings::default(),
            alert_after: NonZeroU32::new(2),
            build: Box::new(|| Ok(Box::new(Strict::default()))),
        }],
    }];
    Processor::new("p", "s", limits, targets).expect("a valid configuration")
}

/// The results of reading every lane once from start to end, by lane and in order.
fn undisturbed(plan: &Plan) -> BTreeMap<u32, Vec<CheckResult>> {
    let mut all = BTreeMap::new();
    for (number, records) in (0..).zip(&plan.lanes) {
        let mut processor = processor(plan);
        for (position, there) in (0_u32..).zip(records) {
            let payload: &[u8] = if *there { br#"{"a":1}"# } else { b"{}" };
            let mut record = Record::new(number, u128::from(position), Some(payload));
            record.timestamp_ms = Some(i64::from(position) * 1000);
            let _ = processor.record(record);
        }
        let windows = processor.take_closed().into_iter();
        all.insert(number, windows.flat_map(|window| window.results).collect());
    }
    all
}

/// Runs the plan with its workers, and returns the broker at the end and the saved state.
fn run(plan: &Plan) -> (Shared, Option<Snapshot>) {
    let stop = CancellationToken::new();
    let broker = Arc::new(Mutex::new(Broker {
        plan: plan.clone(),
        moves: plan.moves.iter().copied().collect(),
        polls: 0,
        owners: (0..plan.lanes.len())
            .map(|lane| lane % plan.workers)
            .collect(),
        untold: BTreeSet::new(),
        committed: vec![0; plan.lanes.len()],
        ends: undisturbed(plan)
            .values()
            .map(|results| {
                results
                    .last()
                    .map_or(0, |last| last.window.last_position + 1)
            })
            .collect(),
        stored: Vec::new(),
        stop: stop.clone(),
    }));
    let state = Memory {
        saves: plan.saves.iter().copied().collect(),
        saved: Arc::default(),
    };
    let member = |number| -> Box<dyn Source> {
        Box::new(Member {
            number,
            next: BTreeMap::new(),
            polls: 0,
            broker: Arc::clone(&broker),
            state: state.clone(),
        })
    };
    let sink = Sink {
        publishes: plan.publishes.iter().copied().collect(),
        broker: Arc::clone(&broker),
    };
    let outputs: Vec<(String, Box<dyn Output>)> = vec![("sink".into(), Box::new(sink))];
    let runner = PipelineRunner::new("p".into(), member(0), outputs, processor(plan), stop)
        .keeping(Box::new(state.clone()));
    let mut runner = (1..plan.workers).fold(runner, |runner, number| {
        runner.with_worker(member(number), processor(plan))
    });
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime")
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(3600), runner.run())
                .await
                .expect("an end")
                .expect("a clean end");
        });
    let saved = state.saved.lock().expect("no poisoned lock").take();
    (broker, saved)
}

proptest! {
    #[test]
    fn lanes_that_move_between_workers_change_no_result(plan in plans()) {
        let expected = undisturbed(&plan);
        let (broker, saved) = run(&plan);
        let broker = lock(&broker);

        let right: BTreeMap<&str, &CheckResult> =
            expected.values().flatten().map(|result| (result.id.as_str(), result)).collect();
        let mut first_time: BTreeMap<u32, Vec<&str>> =
            expected.keys().map(|&lane| (lane, Vec::new())).collect();
        let (mut seen, mut exact) = (BTreeSet::new(), BTreeSet::new());
        for result in &broker.stored {
            let id = result.id.as_str();
            if seen.insert(id) {
                first_time.entry(result.window.lane).or_default().push(id);
            }
            let Some(&right) = right.get(id) else {
                return Err(TestCaseError::fail(format!("a new result: {result:?}")));
            };
            if result == right {
                exact.insert(id);
                continue;
            }
            // Who reads on in a lane that it lost may know less of the row: late, never false.
            prop_assert!(plan.late.contains(&true), "{:?} instead of {:?}", result, right);
            let row = |result: &CheckResult| result.alert.map(|alert| alert.consecutive_failures);
            prop_assert!(row(result) < row(right), "{:?} instead of {:?}", result, right);
            let mut same = result.clone();
            same.alert = right.alert;
            prop_assert_eq!(&same, right);
        }
        // None is missing, those of a lane came in order, and each came as it should be.
        let ids = |results: &Vec<CheckResult>| results.iter().map(|r| r.id.clone()).collect();
        let in_order: BTreeMap<u32, Vec<String>> =
            expected.iter().map(|(&lane, results)| (lane, ids(results))).collect();
        prop_assert_eq!(format!("{first_time:?}"), format!("{in_order:?}"));
        prop_assert_eq!(exact.len(), right.len());

        let mut counters = saved.map_or_default(|saved| saved.alerts).into_iter();
        for (lane, results) in &expected {
            let Some(last) = results.last() else { continue };
            // All of it is committed, and the saved count is that of the last window.
            let position = last.window.last_position;
            prop_assert_eq!(broker.committed[*lane as usize], position + 1);
            let counter = counters.find(|counter| counter.lane == *lane).expect("a counter");
            let failures = last.alert.expect("counted").consecutive_failures;
            prop_assert_eq!(counter.windows.last(), Some(&(position, failures)));
        }
    }
}
