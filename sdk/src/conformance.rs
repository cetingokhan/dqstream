// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The test kit that every source, output and check has to pass.
//!
//! A provider describes its source, output or check in a small fixture, and calls the checks from
//! its own tests. The kit adds nothing to a normal build: it is behind the cargo feature
//! `conformance`, which a provider switches on in its `[dev-dependencies]`. It needs no async
//! runtime of its own: the checks are `async` functions that the test drives, and they wait
//! with deadlines around [`Source::poll`], never with fixed sleeps. A failed check panics, as
//! a test does, and says what was expected.
//!
//! What a source has to do:
//!
//! * hand over every record exactly once, the positions of a lane only growing, and return
//!   `Ok(0)` when there is nothing more ([`source_hands_over_each_record_once`]);
//! * hand over the same records again to a source opened later, as long as nothing was committed
//!   ([`source_replays_what_is_not_committed`]);
//! * continue after the committed position, losing nothing and repeating nothing older, and take
//!   an empty commit or the same positions twice ([`source_continues_after_a_commit`]);
//! * keep a record that the handler does not take, end the poll, and hand it over first in the
//!   next one ([`source_keeps_a_record_that_is_not_taken`]);
//! * report a failure as the kind of [`Error`] its documentation promises
//!   ([`source_reports_errors_by_class`]);
//! * commit nothing of a lane that was taken away and that it has not reported yet, and report
//!   it in [`Source::stand_by`] or the next [`Source::poll`]
//!   ([`source_commits_nothing_of_a_lost_lane`]);
//! * refuse to be shared by several workers with [`Error::Config`], or hand over every record to
//!   one of them ([`source_shares_its_stream_or_refuses`]).
//!
//! What an output has to do:
//!
//! * return `Ok` from `publish` only when the results can be read back
//!   ([`output_stores_what_it_publishes`]);
//! * take an empty slice, and the same results twice, which is what at-least-once delivery
//!   allows ([`output_accepts_nothing_and_repeats`]);
//! * report a failure as the kind of [`Error`] its documentation promises
//!   ([`output_reports_errors_by_class`]).
//!
//! What a check has to do:
//!
//! * allocate nothing for each record: windows of 1,000 and of 4,000 records make as many
//!   allocations in all ([`check_does_not_allocate_per_record`]). The same test serves the
//!   engine's own path from record to window ([`windows_do_not_allocate_per_record`]).
//!
//! ```ignore
//! struct Fixture { /* the stream, and a way to open a source on it */ }
//!
//! impl SourceFixture for Fixture {
//!     fn open(&self) -> Result<Box<dyn Source>, Error> { /* a new source, as after a restart */ }
//!     fn lanes(&self) -> Vec<(u32, Vec<u128>)> { vec![(0, vec![0, 1, 2])] }
//! }
//!
//! #[tokio::test]
//! async fn passes_the_conformance_kit() {
//!     conformance::check_source(Fixture::new).await;
//! }
//! ```
//!
//! # The allocation test
//!
//! It counts allocations with the [`stats_alloc`](https://docs.rs/stats_alloc) crate, which only
//! this feature brings in, and which this module does not re-export. A library cannot choose the
//! allocator of a program, so the test crate installs the counting one, with `stats_alloc` among
//! its own `[dev-dependencies]`, and hands it to the kit. `INSTRUMENTED_SYSTEM` is a static that
//! needs no `unsafe` to use, so the crate can stay under `unsafe_code = "forbid"`:
//!
//! ```ignore
//! use std::alloc::System;
//! use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};
//!
//! #[global_allocator]
//! static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;
//!
//! // One test only in this file: the counters are those of the whole process, so a test that
//! // runs at the same time would add its own allocations to the count.
//! #[test]
//! fn observe_does_not_allocate_per_record() {
//!     conformance::check_does_not_allocate_per_record(GLOBAL, &Fixture);
//! }
//! ```
//!
//! The file is a test of its own (`tests/allocation.rs`), because a test binary has one global
//! allocator and its tests run in parallel threads. Even then the test is not alone: the thread of
//! the test harness allocates a few times while the test starts. So the kit measures several times
//! and keeps the smallest count, because another thread can only add to it. The kit fails if the
//! allocator it is given is not the one that counts.

use std::{
    alloc::System,
    collections::BTreeMap,
    fmt,
    future::poll_fn,
    num::NonZeroUsize,
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use stats_alloc::{Region, StatsAlloc};

use crate::{
    BoxFuture, Check, CheckId, CheckResult, CloseReason, Error, Flow, Observation, Output,
    RESULT_SCHEMA_VERSION, Record, RecordHandler, Records, Severity, Source, Status, Value, Window,
};

/// How long a check waits for something that has to happen, such as the records of a stream to
/// arrive. Generous, because a source that replays may first wait half a minute for its group to
/// notice that the one before it is gone, and the machine may be loaded.
const WAIT: Duration = if cfg!(test) {
    // The sources of the tests here are in memory, and one of them never hands over anything.
    Duration::from_millis(100)
} else {
    Duration::from_secs(120)
};

/// How many records the kit asks for in one poll; small, so that a stream takes several polls.
const BATCH: usize = 3;

/// How many records a window of the smaller size has in the allocation test.
const SMALL_WINDOW: usize = 1_000;

/// How many records a window of the larger size has in the allocation test.
const LARGE_WINDOW: usize = 4_000;

/// How many windows of each size the allocation test counts, after the one that warms up.
const COUNTED_WINDOWS: usize = 5;

/// How many times the allocation test measures each size. The smallest count is the one that has
/// nothing, or the least, of what other threads allocated meanwhile.
const MEASUREMENTS: usize = 5;

/// The records of a stream: for each lane, the positions of its records, oldest first.
type Lanes = Vec<(u32, Vec<u128>)>;

/// The kind of [`Error`] that a failure has to be reported as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// [`Error::Config`]: the settings are wrong.
    Config,
    /// [`Error::Transient`]: trying again may help.
    Transient,
    /// [`Error::Permanent`]: trying again cannot help.
    Permanent,
}

impl ErrorClass {
    /// The kind of an error.
    ///
    /// # Arguments
    ///
    /// * `error` - what a provider reported.
    #[must_use]
    pub fn of(error: &Error) -> Self {
        match error {
            Error::Config(_) => Self::Config,
            Error::Transient(_) => Self::Transient,
            Error::Permanent(_) => Self::Permanent,
        }
    }
}

/// A source or output that cannot work, with the kind of error it has to report.
pub struct Unusable<T> {
    /// The kind of error the provider has to report, whether when opening or at first use.
    pub expected: ErrorClass,
    /// What opening gave: the error, if the provider refuses at that point, or the source or
    /// output, which then has to fail when it is first polled or published to.
    pub opened: Result<T, Error>,
}

impl<T> fmt::Debug for Unusable<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unusable")
            .field("expected", &self.expected)
            .field("refused_at_opening", &self.opened.is_err())
            .finish()
    }
}

/// A stream that a source can be opened on, and what it holds.
///
/// A fixture belongs to one check: a commit made in one check must not be seen by the next, so
/// give each check a new stream, for example a new consumer group or position file.
/// [`check_source`] builds a fixture for each check.
pub trait SourceFixture {
    /// Opens a new source on the stream, as a process that starts again would: it knows nothing
    /// of other sources opened before, but sees what they committed. The kit drops a source
    /// before it opens the next, unless they accept to share the stream.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the source cannot be opened.
    fn open(&self) -> Result<Box<dyn Source>, Error>;

    /// What the stream holds: for each lane, the positions of its records, growing. At least one
    /// lane has two records. A position that no record has, such as a line that is blank, is
    /// left out.
    fn lanes(&self) -> Vec<(u32, Vec<u128>)>;

    /// Takes `lane` away from the source that was opened last, as when a partition moves to
    /// another instance, without the source having reported it yet. Returns `false`, which is
    /// the default, for a source that never loses a lane; [`source_commits_nothing_of_a_lost_lane`]
    /// then does nothing.
    ///
    /// # Arguments
    ///
    /// * `lane` - one of the lanes of [`SourceFixture::lanes`].
    fn take_away(&self, lane: u32) -> bool {
        let _ = lane;
        false
    }

    /// Sources that cannot work, each with the kind of error it has to report. None by default,
    /// for a provider that cannot offer one cheaply; its documentation page then says which
    /// error cases its own tests cover.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Source>>> {
        Vec::new()
    }
}

/// A place that an output can be opened on, and a way to read back what it stored.
///
/// Like [`SourceFixture`], a fixture belongs to one check and starts empty.
pub trait OutputFixture {
    /// Opens a new output on the place, which is empty.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the output cannot be opened.
    fn open(&self) -> Result<Box<dyn Output>, Error>;

    /// Reads back what was stored, in the order it was published. Reading may take longer than
    /// storing, as when a consumer has to connect first, so this waits up to its own deadline
    /// until `at_least` results are there, and then returns all it has. It panics if they do
    /// not come.
    ///
    /// # Arguments
    ///
    /// * `at_least` - how many results the caller has published, and expects to find.
    fn stored(&self, at_least: usize) -> BoxFuture<'_, Vec<CheckResult>>;

    /// Outputs that cannot work, each with the kind of error it has to report. None by default,
    /// for a provider that cannot offer one cheaply; its documentation page then says which
    /// error cases its own tests cover.
    fn unusable(&self) -> Vec<Unusable<Box<dyn Output>>> {
        Vec::new()
    }
}

/// Keeps the lane and position of what a source hands over.
#[derive(Default)]
struct Seen {
    /// The records, in the order they were handed over.
    records: Vec<(u32, u128)>,
}

impl RecordHandler for Seen {
    fn record(&mut self, record: Record<'_>) -> Flow {
        self.records.push((record.lane, record.position));
        Flow::Continue
    }
}

/// What a record holds, copied to compare it with the same record handed over again.
#[derive(PartialEq)]
struct Copied {
    /// Its lane and position.
    place: (u32, u128),
    /// Its time.
    timestamp_ms: Option<i64>,
    /// Its bytes.
    payload: Option<Vec<u8>>,
}

/// Takes a record only when it is handed over for the second time.
#[derive(Default)]
struct Reluctant {
    /// The record that was refused last and has not come again.
    refused: Option<Copied>,
    /// A record was refused in this poll, so no other may follow.
    stopped: bool,
    /// The records that were taken.
    taken: Seen,
}

impl RecordHandler for Reluctant {
    fn record(&mut self, record: Record<'_>) -> Flow {
        let place = (record.lane, record.position);
        assert!(
            !self.stopped,
            "record {place:?} was handed over after one that was not taken, in the same poll"
        );
        let copied = Copied {
            place,
            timestamp_ms: record.timestamp_ms,
            payload: record.payload.map(<[u8]>::to_vec),
        };
        if let Some(refused) = self.refused.take() {
            assert_eq!(
                place, refused.place,
                "a record that was not taken has to come first in the next poll"
            );
            assert!(
                copied == refused,
                "record {place:?} has another time or payload the second time"
            );
            return self.taken.record(record);
        }
        self.refused = Some(copied);
        self.stopped = true;
        Flow::Stop
    }
}

/// The records of a stream, grouped by lane and ordered by lane, each lane in the order it was
/// handed over.
///
/// # Arguments
///
/// * `records` - the lane and position of each record, in the order they came.
fn by_lane(records: &[(u32, u128)]) -> Lanes {
    let mut lanes: BTreeMap<u32, Vec<u128>> = BTreeMap::new();
    for (lane, position) in records {
        lanes.entry(*lane).or_default().push(*position);
    }
    lanes.into_iter().collect()
}

/// What the fixture says the stream holds, checked and ordered by lane.
///
/// # Arguments
///
/// * `fixture` - describes the stream.
fn expected(fixture: &impl SourceFixture) -> Lanes {
    let mut lanes = fixture.lanes();
    lanes.retain(|(_, positions)| !positions.is_empty());
    lanes.sort_by_key(|(lane, _)| *lane);
    assert!(
        lanes.windows(2).all(|pair| pair[0].0 != pair[1].0),
        "the fixture lists a lane twice"
    );
    for (lane, positions) in &lanes {
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "the fixture's positions in lane {lane} do not grow"
        );
    }
    assert!(
        lanes.iter().any(|(_, positions)| positions.len() >= 2),
        "the fixture needs a lane with at least two records"
    );
    lanes
}

/// Opens a source, and stops the check if that fails.
///
/// # Arguments
///
/// * `fixture` - the stream.
/// * `step` - what the check is doing, for the message.
fn open(fixture: &impl SourceFixture, step: &str) -> Box<dyn Source> {
    fixture
        .open()
        .unwrap_or_else(|error| panic!("{step}: cannot open a source: {error}"))
}

/// Polls once, and checks that the source returned what it handed over.
///
/// # Arguments
///
/// * `source` - what is polled.
/// * `seen` - collects the records.
/// * `step` - what the check is doing, for the message.
async fn poll_once(source: &mut dyn Source, seen: &mut Seen, step: &str) -> usize {
    let before = seen.records.len();
    let count = source
        .poll(BATCH, seen)
        .await
        .unwrap_or_else(|error| panic!("{step}: poll failed: {error}"));
    let handed_over = seen.records.len() - before;
    assert_eq!(
        count, handed_over,
        "{step}: poll returned {count} but handed over {handed_over} records"
    );
    assert!(
        count <= BATCH,
        "{step}: poll returned {count} records, more than the {BATCH} asked for"
    );
    count
}

/// Reads until the source has handed over `lanes`, which it must do exactly.
///
/// # Arguments
///
/// * `source` - what is read.
/// * `lanes` - the records it has to hand over.
/// * `step` - what the check is doing, for the message.
async fn read(source: &mut dyn Source, lanes: &Lanes, step: &str) {
    let total: usize = lanes.iter().map(|(_, positions)| positions.len()).sum();
    let deadline = Instant::now() + WAIT;
    let mut seen = Seen::default();
    while seen.records.len() < total {
        assert!(
            Instant::now() < deadline,
            "{step}: {} of {total} records arrived within {WAIT:?}",
            seen.records.len()
        );
        poll_once(source, &mut seen, step).await;
    }
    assert_eq!(
        by_lane(&seen.records),
        *lanes,
        "{step}: not the records of the stream, as (lane, positions)"
    );
}

/// Reads as [`read`] does, and then checks that another poll returns `Ok(0)`. That poll waits
/// for the source to give up, so it is left to the reads that a check judges.
///
/// # Arguments
///
/// * `source` - what is read.
/// * `lanes` - the records it has to hand over, and no others.
/// * `step` - what the check is doing, for the message.
async fn read_to_the_end(source: &mut dyn Source, lanes: &Lanes, step: &str) {
    read(source, lanes, step).await;
    let more = poll_once(source, &mut Seen::default(), step).await;
    assert_eq!(
        more, 0,
        "{step}: poll handed over more records, though the stream has no more"
    );
}

/// What to commit: in each lane the position in the middle, so that records stay after it.
///
/// # Arguments
///
/// * `lanes` - the whole stream.
fn commit_point(lanes: &Lanes) -> Vec<(u32, u128)> {
    lanes
        .iter()
        .map(|(lane, positions)| (*lane, positions[(positions.len() - 1) / 2]))
        .collect()
}

/// What follows [`commit_point`] in each lane.
///
/// # Arguments
///
/// * `lanes` - the whole stream.
fn after_commit(lanes: &Lanes) -> Lanes {
    lanes
        .iter()
        .map(|(lane, positions)| (*lane, positions[(positions.len() - 1) / 2 + 1..].to_vec()))
        .filter(|(_, positions)| !positions.is_empty())
        .collect()
}

/// A source hands over every record of the stream exactly once, the positions of a lane growing,
/// and returns `Ok(0)` when there is nothing more.
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if the source fails, hands over a record twice or not at all, or in another order, or
/// does not return what it handed over.
pub async fn source_hands_over_each_record_once(fixture: &impl SourceFixture) {
    let lanes = expected(fixture);
    let mut source = open(fixture, "first read");
    read_to_the_end(&mut *source, &lanes, "first read").await;
}

/// A source opened after another that committed nothing hands over the same records again, and
/// an empty commit does not change that.
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if either source fails, the second does not hand over the same records, or the empty
/// commit fails.
pub async fn source_replays_what_is_not_committed(fixture: &impl SourceFixture) {
    let lanes = expected(fixture);
    let mut first = open(fixture, "first source");
    read(&mut *first, &lanes, "first source").await;
    first
        .commit(&[])
        .await
        .unwrap_or_else(|error| panic!("an empty commit failed: {error}"));
    drop(first);

    let mut second = open(fixture, "second source");
    read_to_the_end(&mut *second, &lanes, "second source, after an empty commit").await;
}

/// A source opened after another that committed hands over what follows the committed
/// positions, nothing older and nothing less. Committing the same positions twice succeeds.
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if a source fails, a commit fails, or the second source does not hand over exactly the
/// records after the committed positions.
pub async fn source_continues_after_a_commit(fixture: &impl SourceFixture) {
    let lanes = expected(fixture);
    let positions = commit_point(&lanes);
    let mut first = open(fixture, "first source");
    read(&mut *first, &lanes, "first source").await;
    for round in ["first", "second"] {
        first
            .commit(&positions)
            .await
            .unwrap_or_else(|error| panic!("the {round} commit of {positions:?} failed: {error}"));
    }
    drop(first);

    let mut second = open(fixture, "second source");
    read_to_the_end(&mut *second, &after_commit(&lanes), "after a commit").await;
}

/// A source keeps a record that the handler does not take: it ends the poll without counting it,
/// and hands it over first, unchanged, in the next poll. Every record is refused once here, and
/// in the end each was taken exactly once.
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if the source fails, hands over another record after or instead of the refused one,
/// counts it, or loses or repeats a record.
pub async fn source_keeps_a_record_that_is_not_taken(fixture: &impl SourceFixture) {
    let step = "refusing each record once";
    let lanes = expected(fixture);
    let total: usize = lanes.iter().map(|(_, positions)| positions.len()).sum();
    let mut source = open(fixture, step);
    let mut handler = Reluctant::default();
    let deadline = Instant::now() + WAIT;
    while handler.taken.records.len() < total {
        assert!(
            Instant::now() < deadline,
            "{step}: {} of {total} records were taken within {WAIT:?}",
            handler.taken.records.len()
        );
        let before = handler.taken.records.len();
        handler.stopped = false;
        let count = source
            .poll(BATCH, &mut handler)
            .await
            .unwrap_or_else(|error| panic!("{step}: poll failed: {error}"));
        assert_eq!(
            count,
            handler.taken.records.len() - before,
            "{step}: poll has to return how many records were taken"
        );
    }
    assert_eq!(
        by_lane(&handler.taken.records),
        lanes,
        "{step}: not the records of the stream, as (lane, positions)"
    );
}

/// A source that cannot work reports the kind of error the fixture says it must, when it is
/// opened or at its first poll. Does nothing if the fixture offers none.
///
/// # Arguments
///
/// * `fixture` - offers the sources that cannot work.
///
/// # Panics
///
/// Panics if such a source reports no error, or another kind of error.
pub async fn source_reports_errors_by_class(fixture: &impl SourceFixture) {
    for (index, unusable) in fixture.unusable().into_iter().enumerate() {
        let step = format!("unusable source {index}");
        let error = match unusable.opened {
            Err(error) => error,
            Ok(mut source) => {
                let deadline = Instant::now() + WAIT;
                let mut seen = Seen::default();
                loop {
                    assert!(
                        Instant::now() < deadline,
                        "{step}: no error within {WAIT:?}"
                    );
                    if let Err(error) = source.poll(BATCH, &mut seen).await {
                        break error;
                    }
                }
            }
        };
        assert_eq!(
            ErrorClass::of(&error),
            unusable.expected,
            "{step}: reported {error:?}"
        );
    }
}

/// A source commits nothing of a lane that was taken away and that it has not reported yet, and
/// reports it, through `stand_by` or the next `poll`. A source opened later reads that lane from
/// where it was last committed, here from its start, and the others after what was committed.
/// Does nothing if the fixture cannot take a lane away.
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if a source fails, stores a position of the lost lane, does not report the lane, or
/// reports another.
pub async fn source_commits_nothing_of_a_lost_lane(fixture: &impl SourceFixture) {
    let step = "losing a lane";
    let lanes = expected(fixture);
    let lost = lanes[0].0;
    let mut first = open(fixture, step);
    read(&mut *first, &lanes, step).await;
    if !fixture.take_away(lost) {
        return;
    }
    first
        .commit(&commit_point(&lanes))
        .await
        .unwrap_or_else(|error| panic!("{step}: the commit failed: {error}"));

    let mut reported = Vec::new();
    stand_by_once(&mut *first, &mut reported, step).await;
    let mut handler = Losses::default();
    first
        .poll(BATCH, &mut handler)
        .await
        .unwrap_or_else(|error| panic!("{step}: poll failed: {error}"));
    reported.append(&mut handler.lanes);
    assert_eq!(reported, [lost], "{step}: the lanes reported as taken away");
    drop(first);

    let mut left = after_commit(&lanes);
    left.retain(|(lane, _)| *lane != lost);
    left.push(lanes[0].clone());
    left.sort_by_key(|(lane, _)| *lane);
    let mut second = open(fixture, "second source");
    read_to_the_end(&mut *second, &left, "after the loss of a lane").await;
}

/// Lets `stand_by` run up to the first thing it waits for, and drops it there.
///
/// # Arguments
///
/// * `source` - what stands by.
/// * `reported` - gets the lanes it reports until then.
/// * `step` - what the check is doing, for the message.
async fn stand_by_once(source: &mut dyn Source, reported: &mut Vec<u32>, step: &str) {
    let mut note = |lanes: &[u32]| reported.extend_from_slice(lanes);
    let mut standing = source.stand_by(&mut note);
    poll_fn(|context| {
        if let Poll::Ready(error) = standing.as_mut().poll(context) {
            panic!("{step}: standing by failed: {error}");
        }
        Poll::Ready(())
    })
    .await;
}

/// Keeps the lanes a source says it lost.
#[derive(Default)]
struct Losses {
    /// In the order they were reported.
    lanes: Vec<u32>,
}

impl RecordHandler for Losses {
    fn record(&mut self, _: Record<'_>) -> Flow {
        Flow::Continue
    }

    fn revoked(&mut self, lanes: &[u32]) {
        self.lanes.extend_from_slice(lanes);
    }
}

/// What one of several sources that share a stream has handed over and not lost since.
#[derive(Default)]
struct Share {
    /// The records of the lanes it has.
    seen: Seen,
}

impl RecordHandler for Share {
    fn record(&mut self, record: Record<'_>) -> Flow {
        self.seen.record(record)
    }

    fn revoked(&mut self, lanes: &[u32]) {
        self.seen.records.retain(|(lane, _)| !lanes.contains(lane));
    }
}

/// Two sources that accept to share the stream hand over every record between them: once both
/// are quiet, each lane was read by one of them alone, not counting what was given before a lane
/// was taken away, and both have a lane if the stream has two. A source that cannot be shared
/// refuses with [`Error::Config`].
///
/// # Arguments
///
/// * `fixture` - the stream, which nothing was committed to.
///
/// # Panics
///
/// Panics if a source refuses with another kind of error or fails, if a record is missing or was
/// given to both, if both read the same lane, or if one of them gets no lane though there are two.
pub async fn source_shares_its_stream_or_refuses(fixture: &impl SourceFixture) {
    let step = "sharing the stream";
    let two = NonZeroUsize::MIN.saturating_add(1);
    let mut first = open(fixture, step);
    match first.share(two) {
        Ok(()) => {}
        Err(Error::Config(_)) => return,
        Err(error) => panic!("{step}: refused with {error:?} instead of Error::Config"),
    }
    let mut second = open(fixture, step);
    second
        .share(two)
        .unwrap_or_else(|error| panic!("{step}: only the first source accepted: {error}"));

    let lanes = expected(fixture);
    let total: usize = lanes.iter().map(|(_, positions)| positions.len()).sum();
    let deadline = Instant::now() + WAIT;
    let (mut one, mut other) = (Share::default(), Share::default());
    loop {
        // At the same time, because lanes may move only while both are polled.
        let polled = {
            let mut polls = (
                pin!(first.poll(BATCH, &mut one)),
                pin!(second.poll(BATCH, &mut other)),
            );
            let mut counts = (None, None);
            poll_fn(|context| {
                if counts.0.is_none()
                    && let Poll::Ready(count) = polls.0.as_mut().poll(context)
                {
                    counts.0 = Some(count);
                }
                if counts.1.is_none()
                    && let Poll::Ready(count) = polls.1.as_mut().poll(context)
                {
                    counts.1 = Some(count);
                }
                match (counts.0.take(), counts.1.take()) {
                    (Some(one), Some(other)) => Poll::Ready([one, other]),
                    waiting => {
                        counts = waiting;
                        Poll::Pending
                    }
                }
            })
            .await
        };
        let quiet = polled
            .into_iter()
            .all(|count| count.unwrap_or_else(|error| panic!("{step}: poll failed: {error}")) == 0);
        let records = [&one.seen.records[..], &other.seen.records[..]].concat();
        if quiet && records.len() >= total {
            assert_eq!(
                by_lane(&records),
                lanes,
                "{step}: not the records of the stream, as (lane, positions)"
            );
            let [one, other] =
                [&one.seen, &other.seen].map(|seen| lane_numbers(&by_lane(&seen.records)));
            assert!(
                one.iter().all(|lane| !other.contains(lane)),
                "{step}: both sources read a lane, one {one:?} and the other {other:?}"
            );
            // One source may read everything until the other has joined it.
            if lanes.len() < 2 || !(one.is_empty() || other.is_empty()) {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "{step}: within {WAIT:?}, {} of {total} records arrived, or more kept coming, or one \
             source got no lane",
            records.len()
        );
    }
}

/// The numbers of some lanes.
///
/// # Arguments
///
/// * `lanes` - what was read of each.
fn lane_numbers(lanes: &Lanes) -> Vec<u32> {
    lanes.iter().map(|(lane, _)| *lane).collect()
}

/// Runs every check on sources, each on a fixture of its own.
///
/// # Arguments
///
/// * `new_fixture` - builds a fixture with a stream that nothing was committed to; called once
///   for each check.
///
/// # Panics
///
/// Panics if a check fails.
pub async fn check_source<F: SourceFixture>(new_fixture: impl Fn() -> F) {
    source_hands_over_each_record_once(&new_fixture()).await;
    source_replays_what_is_not_committed(&new_fixture()).await;
    source_continues_after_a_commit(&new_fixture()).await;
    source_keeps_a_record_that_is_not_taken(&new_fixture()).await;
    source_reports_errors_by_class(&new_fixture()).await;
    source_commits_nothing_of_a_lost_lane(&new_fixture()).await;
    source_shares_its_stream_or_refuses(&new_fixture()).await;
}

/// The smallest valid results, in the order of their positions: all of one lane, each with an
/// id of its own.
///
/// # Arguments
///
/// * `count` - how many results to make.
fn results(count: u64) -> Vec<CheckResult> {
    (0..count)
        .map(|index| CheckResult {
            schema_version: RESULT_SCHEMA_VERSION,
            id: format!("conformance-{index}"),
            pipeline: "conformance".to_string(),
            window: Window {
                stream: "conformance".to_string(),
                lane: 0,
                first_position: u128::from(index),
                last_position: u128::from(index),
                record_count: 1,
                start_time: None,
                end_time: None,
                close_reason: CloseReason::Count,
            },
            target: "field".to_string(),
            check: CheckId {
                name: "conformance".to_string(),
                kind: "conformance".to_string(),
            },
            status: Status::Passed,
            severity: Severity::Info,
            observed: None,
            threshold: None,
            records: Records {
                evaluated: 1,
                malformed: 0,
            },
            violations: None,
            alert: None,
            message: "within limits".to_string(),
            details: serde_json::Map::new(),
        })
        .collect()
}

/// Opens an output, and stops the check if that fails.
///
/// # Arguments
///
/// * `fixture` - the place.
fn open_output(fixture: &impl OutputFixture) -> Box<dyn Output> {
    fixture
        .open()
        .unwrap_or_else(|error| panic!("cannot open an output: {error}"))
}

/// An output returns `Ok` from `publish` only when the results can be read back, as they were
/// published.
///
/// # Arguments
///
/// * `fixture` - the place, which is empty.
///
/// # Panics
///
/// Panics if publishing fails, or what is read back is not what was published.
pub async fn output_stores_what_it_publishes(fixture: &impl OutputFixture) {
    let published = results(3);
    let mut output = open_output(fixture);
    output
        .publish(&published)
        .await
        .unwrap_or_else(|error| panic!("publish failed: {error}"));
    assert_eq!(
        fixture.stored(published.len()).await,
        published,
        "what was read back is not what was published"
    );
}

/// An output takes an empty slice, which stores nothing, and the same results twice, which may
/// store them twice: delivery is at-least-once, and the ids tell the copies apart.
///
/// # Arguments
///
/// * `fixture` - the place, which is empty.
///
/// # Panics
///
/// Panics if publishing fails, or if anything but the results, each at least once and the first
/// copies in their order, is read back.
pub async fn output_accepts_nothing_and_repeats(fixture: &impl OutputFixture) {
    let published = results(3);
    let mut output = open_output(fixture);
    output
        .publish(&[])
        .await
        .unwrap_or_else(|error| panic!("publishing nothing failed: {error}"));
    for round in ["first", "second"] {
        output
            .publish(&published)
            .await
            .unwrap_or_else(|error| panic!("the {round} publish of the same results: {error}"));
    }

    let mut distinct: Vec<CheckResult> = Vec::new();
    for result in fixture.stored(published.len()).await {
        if !distinct.iter().any(|before| before.id == result.id) {
            distinct.push(result);
        }
    }
    assert_eq!(
        distinct, published,
        "what was read back, without repeated ids, is not what was published"
    );
}

/// An output that cannot work reports the kind of error the fixture says it must, when it is
/// opened or at its first publish. Does nothing if the fixture offers none.
///
/// # Arguments
///
/// * `fixture` - offers the outputs that cannot work.
///
/// # Panics
///
/// Panics if such an output reports no error, or another kind of error.
pub async fn output_reports_errors_by_class(fixture: &impl OutputFixture) {
    for (index, unusable) in fixture.unusable().into_iter().enumerate() {
        let step = format!("unusable output {index}");
        let error = match unusable.opened {
            Err(error) => error,
            Ok(mut output) => match output.publish(&results(1)).await {
                Err(error) => error,
                Ok(()) => panic!("{step}: published without an error"),
            },
        };
        assert_eq!(
            ErrorClass::of(&error),
            unusable.expected,
            "{step}: reported {error:?}"
        );
    }
}

/// Runs every check on outputs, each on a fixture of its own.
///
/// # Arguments
///
/// * `new_fixture` - builds a fixture with an empty place; called once for each check.
///
/// # Panics
///
/// Panics if a check fails.
pub async fn check_output<F: OutputFixture>(new_fixture: impl Fn() -> F) {
    output_stores_what_it_publishes(&new_fixture()).await;
    output_accepts_nothing_and_repeats(&new_fixture()).await;
    output_reports_errors_by_class(&new_fixture()).await;
}

/// A check, and the values of a stream to give it, for [`check_does_not_allocate_per_record`].
pub trait CheckFixture {
    /// Builds a new instance of the check, as the engine builds one for each lane.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the check cannot be built.
    fn check(&self) -> Result<Box<dyn Check>, Error>;

    /// The configured field of `count` records, as the engine lends it to the check.
    ///
    /// Give what a healthy stream holds, so that every window passes: the kinds of value that
    /// real records have, a few of them missing or null, and, for a check that remembers values,
    /// values that are all different, which is the most it has to remember. A window that does
    /// not pass fails the test, because a check that is given nothing it works with does
    /// little, and proves nothing.
    ///
    /// # Arguments
    ///
    /// * `count` - how many records; the kit asks for 1,000 and for 4,000.
    fn values(&self, count: usize) -> Vec<Value<'_>>;

    /// How many allocations the check makes for each record, if it cannot do without; 0, the
    /// default, for none.
    ///
    /// A number above 0 is an exception to the rule that a record costs no allocation. Write the
    /// reason and the measure in the doc comment of the override. The number is exact: a check
    /// that comes to allocate less or more than it says fails the test, so that an improvement
    /// is not missed.
    fn allocations_per_record(&self) -> usize {
        0
    }
}

/// A check allocates nothing for each record: windows of 1,000 and of 4,000 records make as
/// many allocations in all, once a first window has warmed the check up.
///
/// What a window costs, such as the message of `finish`, is the same for both sizes, and so does
/// not count; what a record costs shows as the difference. The first window of each size is not
/// counted, because a check makes what it keeps between windows then, such as the cache of a
/// regular expression or the room of a set. Then five more windows of each size are counted.
/// All of this is done five times, each time with a new check, and the smallest count of each size
/// is compared: other threads, such as that of the test harness, can only add to a count.
///
/// The counters are those of the whole process, so the file of the test has this one test only,
/// and installs `allocator` as the global allocator ([the module](self) shows how).
///
/// # Arguments
///
/// * `allocator` - the counting allocator that the test crate installed as the global one.
/// * `fixture` - the check, and the values to give it.
///
/// # Panics
///
/// Panics if the allocator does not count, the check cannot be built, a window does not pass, or
/// the larger windows make more allocations than the smaller ones, by more than the fixture
/// allows for each additional record.
#[track_caller]
pub fn check_does_not_allocate_per_record<F: CheckFixture>(
    allocator: &StatsAlloc<System>,
    fixture: &F,
) {
    let what = std::any::type_name::<F>();
    assert_allocations_do_not_grow(
        allocator,
        what,
        fixture.allocations_per_record(),
        |records| {
            let mut check = fixture
                .check()
                .unwrap_or_else(|error| panic!("{what}: cannot build the check: {error}"));
            let values = fixture.values(records);
            assert_eq!(
                values.len(),
                records,
                "{what}: the fixture gave {} values for {records} records",
                values.len()
            );
            move || {
                for (position, value) in (0..).zip(&values) {
                    check.observe(Observation::new(position, *value));
                }
                let outcome = check.finish();
                assert_eq!(
                    outcome.status,
                    Status::Passed,
                    "{what}: a window of {records} records did not pass ({}); the values are \
                     not those of a healthy stream",
                    outcome.message
                );
            }
        },
    );
}

/// Handling the records of a window allocates nothing for each record: windows of 1,000 and of
/// 4,000 records make as many allocations in all, once a first window has warmed the code up.
///
/// This is the test of [`check_does_not_allocate_per_record`] for anything that takes records
/// and completes windows, such as the processor of the engine. It counts as that test does.
///
/// # Arguments
///
/// * `allocator` - the counting allocator that the test crate installed as the global one.
/// * `what` - what is tested, for the message.
/// * `allowed_per_record` - how many allocations a record costs, if it cannot do without; 0 for
///   none. It is an exception to the rule, so explain it where the test names it. The number is
///   exact: handling that comes to allocate less or more than it says fails the test.
/// * `prepare` - gets the number of records of a window, and returns what handles one whole
///   window of that many records, and completes it. It is called once for each measurement of a
///   size, outside the count, and has to return the same work each time; its result is called
///   once to warm up and then for each window that is counted. Make what a window needs in
///   `prepare`, so that it costs nothing in the count: the records, the code that handles them,
///   and their positions, which go on growing from one window to the next.
///
/// # Panics
///
/// Panics if the allocator does not count, or the larger windows make more allocations than the
/// smaller ones, by more than `allowed_per_record` for each additional record.
#[track_caller]
pub fn windows_do_not_allocate_per_record<W: FnMut()>(
    allocator: &StatsAlloc<System>,
    what: &str,
    allowed_per_record: usize,
    prepare: impl Fn(usize) -> W,
) {
    assert_allocations_do_not_grow(allocator, what, allowed_per_record, prepare);
}

/// Counts the allocations of windows of two sizes, and fails if the larger ones make more than
/// `allowed_per_record` for each additional record.
///
/// # Arguments
///
/// * `allocator` - the counting allocator that the test crate installed as the global one.
/// * `what` - what is tested, for the message.
/// * `allowed_per_record` - how many allocations a record costs.
/// * `prepare` - makes what handles one window of the given number of records.
#[track_caller]
fn assert_allocations_do_not_grow<W: FnMut()>(
    allocator: &StatsAlloc<System>,
    what: &str,
    allowed_per_record: usize,
    prepare: impl Fn(usize) -> W,
) {
    assert!(
        counts(allocator),
        "{what}: the allocator given to the kit does not count. Install it in the test crate \
         with `#[global_allocator] static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;` \
         and pass `GLOBAL`"
    );
    // The counters are those of the whole process, so another thread that allocates meanwhile adds
    // to a count, and never takes from it: the smallest count is the closest to the truth.
    let (mut small, mut large) = (usize::MAX, usize::MAX);
    for _ in 0..MEASUREMENTS {
        small = small.min(allocations_of_windows(allocator, SMALL_WINDOW, &prepare));
        large = large.min(allocations_of_windows(allocator, LARGE_WINDOW, &prepare));
    }
    let additional = COUNTED_WINDOWS * (LARGE_WINDOW - SMALL_WINDOW);
    let expected = small + allowed_per_record * additional;
    if large != expected {
        let rate = change_per_record(small, large, additional);
        let advice = if allowed_per_record > 0 && large < expected {
            "That is less than the allowance says: if the code was improved, lower the allowance"
        } else {
            "Allocate when a window ends, in `finish`, or reuse memory that is kept between \
             windows, and not for each record"
        };
        panic!(
            "{what}: {COUNTED_WINDOWS} windows of {SMALL_WINDOW} records made {small} allocations \
             (reallocations included) and {COUNTED_WINDOWS} windows of {LARGE_WINDOW} records made \
             {large}, that is {rate} for each of the {additional} records more; the allowance is \
             {allowed_per_record}. {advice}"
        );
    }
}

/// Whether the allocator counts, which it does only if it is the global allocator of the program.
///
/// # Arguments
///
/// * `allocator` - what the test was given.
fn counts(allocator: &StatsAlloc<System>) -> bool {
    let region = Region::new(allocator);
    drop(std::hint::black_box(Vec::<u8>::with_capacity(1)));
    region.change().allocations > 0
}

/// How many times the allocator was asked for memory while the windows of `records` records were
/// handled, not counting the first one. What other threads allocate meanwhile is in the count.
///
/// # Arguments
///
/// * `allocator` - counts the allocations.
/// * `records` - how many records a window has.
/// * `prepare` - makes what handles one window of that many records.
fn allocations_of_windows<W: FnMut()>(
    allocator: &StatsAlloc<System>,
    records: usize,
    prepare: &impl Fn(usize) -> W,
) -> usize {
    let mut window = prepare(records);
    window();
    let region = Region::new(allocator);
    for _ in 0..COUNTED_WINDOWS {
        window();
    }
    let change = region.change();
    change.allocations + change.reallocations
}

/// The change from `small` to `large` allocations for each of `records` more records, as text
/// with two decimals.
///
/// # Arguments
///
/// * `small` - allocations of the smaller windows.
/// * `large` - allocations of the larger windows.
/// * `records` - how many records the larger windows have more, not 0.
fn change_per_record(small: usize, large: usize, records: usize) -> String {
    let sign = if large < small { "-" } else { "" };
    let hundredths = large.abs_diff(small).saturating_mul(100) / records;
    format!("{sign}{}.{:02}", hundredths / 100, hundredths % 100)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        num::NonZeroUsize,
        sync::{Arc, Mutex},
        task::{Context, Poll, Waker},
    };

    use super::{
        ErrorClass, OutputFixture, SourceFixture, Unusable, check_output, check_source,
        source_commits_nothing_of_a_lost_lane, source_shares_its_stream_or_refuses,
    };
    use crate::{BoxFuture, CheckResult, Error, Flow, Output, Record, RecordHandler, Source};

    /// Drives a future that never has to wait.
    fn block_on<T>(future: impl Future<Output = T>) -> T {
        let waker = Waker::noop();
        let mut future = std::pin::pin!(future);
        match future.as_mut().poll(&mut Context::from_waker(waker)) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("a future of the test waited"),
        }
    }

    /// How a stream in memory goes wrong.
    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        /// Commits are not kept.
        ForgetsCommits,
        /// The first record is handed over once more at the end.
        Repeats,
        /// A record that is not taken is skipped.
        Drops,
        /// The poll goes on after a record that is not taken.
        GoesOn,
        /// A record that is not taken is counted.
        Counts,
        /// A position of a lane that was lost and not reported yet is stored. It also hands over
        /// its last record again and again, so that the failure shows without waiting.
        CommitsLost,
    }

    /// One lane of five records, and what was committed to it.
    #[derive(Clone)]
    struct Memory {
        committed: Arc<Mutex<Option<u128>>>,
        /// The lane was taken away and the source has not reported it yet.
        lost: Arc<Mutex<bool>>,
        fault: Fault,
    }

    struct MemorySource {
        memory: Memory,
        next: u128,
    }

    impl Source for MemorySource {
        fn stream(&self) -> &'static str {
            "memory"
        }

        fn poll<'a>(
            &'a mut self,
            max: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                if std::mem::take(&mut *self.memory.lost.lock().expect("a lock")) {
                    handler.revoked(&[0]);
                }
                let mut count = 0;
                while count < max {
                    let position = match self.next {
                        0..5 => self.next,
                        5 if self.memory.fault == Fault::Repeats => 0,
                        5.. if self.memory.fault == Fault::CommitsLost
                            && self.memory.committed.lock().expect("a lock").is_some() =>
                        {
                            4
                        }
                        _ => break,
                    };
                    let flow = handler.record(Record::new(0, position, Some(b"{}")));
                    match (flow, self.memory.fault) {
                        (Flow::Continue, _) => {}
                        (Flow::Stop, Fault::GoesOn) => continue,
                        (Flow::Stop, Fault::Drops) => {
                            self.next += 1;
                            break;
                        }
                        (Flow::Stop, Fault::Counts) => return Ok(count + 1),
                        (Flow::Stop, _) => break,
                    }
                    self.next += 1;
                    count += 1;
                }
                Ok(count)
            })
        }

        fn commit<'a>(
            &'a mut self,
            positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async move {
                let left_out = *self.memory.lost.lock().expect("a lock")
                    && self.memory.fault != Fault::CommitsLost;
                if let (Some((_, position)), false) = (
                    positions.last(),
                    left_out || self.memory.fault == Fault::ForgetsCommits,
                ) {
                    *self.memory.committed.lock().expect("a lock") = Some(*position);
                }
                Ok(())
            })
        }
    }

    impl SourceFixture for Memory {
        fn open(&self) -> Result<Box<dyn Source>, Error> {
            let next = self
                .committed
                .lock()
                .expect("a lock")
                .map_or(0, |position| position + 1);
            *self.lost.lock().expect("a lock") = false;
            Ok(Box::new(MemorySource {
                memory: self.clone(),
                next,
            }))
        }

        fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
            vec![(0, (0..5).collect())]
        }

        fn take_away(&self, _: u32) -> bool {
            *self.lost.lock().expect("a lock") = true;
            true
        }

        fn unusable(&self) -> Vec<Unusable<Box<dyn Source>>> {
            vec![Unusable {
                expected: ErrorClass::Config,
                opened: Err(Error::Config("no such stream".into())),
            }]
        }
    }

    fn memory(fault: Fault) -> Memory {
        Memory {
            committed: Arc::default(),
            lost: Arc::default(),
            fault,
        }
    }

    #[test]
    fn a_source_that_keeps_its_promises_passes() {
        block_on(check_source(|| memory(Fault::None)));
    }

    #[test]
    #[should_panic(expected = "after a commit")]
    fn a_source_that_forgets_commits_fails() {
        block_on(check_source(|| memory(Fault::ForgetsCommits)));
    }

    #[test]
    #[should_panic(expected = "not the records of the stream")]
    fn a_source_that_repeats_a_record_fails() {
        block_on(check_source(|| memory(Fault::Repeats)));
    }

    #[test]
    #[should_panic(expected = "has to come first in the next poll")]
    fn a_source_that_drops_a_refused_record_fails() {
        block_on(check_source(|| memory(Fault::Drops)));
    }

    #[test]
    #[should_panic(expected = "in the same poll")]
    fn a_source_that_goes_on_after_a_refused_record_fails() {
        block_on(check_source(|| memory(Fault::GoesOn)));
    }

    #[test]
    #[should_panic(expected = "how many records were taken")]
    fn a_source_that_counts_a_refused_record_fails() {
        block_on(check_source(|| memory(Fault::Counts)));
    }

    #[test]
    #[should_panic(expected = "after the loss of a lane")]
    fn a_source_that_commits_a_lost_lane_fails() {
        block_on(source_commits_nothing_of_a_lost_lane(&memory(
            Fault::CommitsLost,
        )));
    }

    /// A stream of two lanes with two records each, and what each source opened on it reads.
    struct Divided(Mutex<Vec<Vec<(u32, u128)>>>);

    impl SourceFixture for Divided {
        fn open(&self) -> Result<Box<dyn Source>, Error> {
            Ok(Box::new(Part(self.0.lock().expect("a lock").remove(0))))
        }

        fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
            vec![(0, vec![0, 1]), (1, vec![0, 1])]
        }
    }

    /// One of the sources of [`Divided`], with what it has to read yet.
    struct Part(Vec<(u32, u128)>);

    impl Source for Part {
        fn stream(&self) -> &'static str {
            "divided"
        }

        fn share(&mut self, _: NonZeroUsize) -> Result<(), Error> {
            Ok(())
        }

        fn poll<'a>(
            &'a mut self,
            _: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                let records = std::mem::take(&mut self.0);
                for (lane, position) in &records {
                    let _ = handler.record(Record::new(*lane, *position, Some(b"{}")));
                }
                Ok(records.len())
            })
        }

        fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Checks two sources that share a stream.
    ///
    /// # Arguments
    ///
    /// * `one` - the lanes and positions the first hands over.
    /// * `other` - those of the second.
    fn share(one: &[(u32, u128)], other: &[(u32, u128)]) {
        let parts = Mutex::new(vec![one.to_vec(), other.to_vec()]);
        block_on(source_shares_its_stream_or_refuses(&Divided(parts)));
    }

    #[test]
    fn sources_that_read_a_lane_each_pass() {
        share(&[(0, 0), (0, 1)], &[(1, 0), (1, 1)]);
    }

    #[test]
    #[should_panic(expected = "sharing the stream: not the records of the stream")]
    fn shared_sources_that_both_read_everything_fail() {
        let all = [(0, 0), (0, 1), (1, 0), (1, 1)];
        share(&all, &all);
    }

    #[test]
    #[should_panic(expected = "both sources read a lane, one [0, 1] and the other [1]")]
    fn shared_sources_that_split_a_lane_fail() {
        share(&[(0, 0), (0, 1), (1, 0)], &[(1, 1)]);
    }

    #[test]
    #[should_panic(expected = "or one source got no lane")]
    fn a_shared_source_that_gets_no_lane_fails() {
        share(&[(0, 0), (0, 1), (1, 0), (1, 1)], &[]);
    }

    #[test]
    #[should_panic(expected = "reported Transient")]
    fn an_error_of_the_wrong_kind_fails() {
        struct Wrong;
        impl SourceFixture for Wrong {
            fn open(&self) -> Result<Box<dyn Source>, Error> {
                unreachable!("only the unusable sources are opened")
            }
            fn lanes(&self) -> Vec<(u32, Vec<u128>)> {
                Vec::new()
            }
            fn unusable(&self) -> Vec<Unusable<Box<dyn Source>>> {
                vec![Unusable {
                    expected: ErrorClass::Permanent,
                    opened: Err(Error::Transient("later".into())),
                }]
            }
        }
        block_on(super::source_reports_errors_by_class(&Wrong));
    }

    /// Results kept in memory; one in `lost` is not.
    #[derive(Clone, Default)]
    struct Shelf {
        stored: Arc<Mutex<Vec<CheckResult>>>,
        loses_the_last: bool,
    }

    struct ShelfOutput(Shelf);

    impl Output for ShelfOutput {
        fn publish<'a>(
            &'a mut self,
            results: &'a [CheckResult],
        ) -> BoxFuture<'a, Result<(), Error>> {
            Box::pin(async move {
                let keep =
                    results.len() - usize::from(self.0.loses_the_last && !results.is_empty());
                self.0
                    .stored
                    .lock()
                    .expect("a lock")
                    .extend_from_slice(&results[..keep]);
                Ok(())
            })
        }
    }

    impl OutputFixture for Shelf {
        fn open(&self) -> Result<Box<dyn Output>, Error> {
            Ok(Box::new(ShelfOutput(self.clone())))
        }

        fn stored(&self, _: usize) -> BoxFuture<'_, Vec<CheckResult>> {
            Box::pin(async { self.stored.lock().expect("a lock").clone() })
        }
    }

    #[test]
    fn an_output_that_keeps_its_promises_passes() {
        block_on(check_output(Shelf::default));
    }

    #[test]
    #[should_panic(expected = "not what was published")]
    fn an_output_that_loses_a_result_fails() {
        block_on(check_output(|| Shelf {
            loses_the_last: true,
            ..Shelf::default()
        }));
    }
}
