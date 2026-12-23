// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The allocation test of the conformance kit finds what it is meant to find, and nothing else.
//!
//! This file has one test and no other: the counters of the allocator are those of the whole
//! process, so a test running at the same time would add its allocations to the count. What the
//! thread of the test harness adds while the test starts, the kit has to leave out.

use std::{
    alloc::System,
    cell::Cell,
    panic::{AssertUnwindSafe, catch_unwind},
    thread,
};

use dqstream_sdk::{
    Check, Error, Observation, Outcome, RecordVerdict, Severity, Status, Value,
    conformance::{
        CheckFixture, check_does_not_allocate_per_record, windows_do_not_allocate_per_record,
    },
};
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// What the kit says when it fails.
fn failure(run: impl FnOnce()) -> String {
    let panic = catch_unwind(AssertUnwindSafe(run)).expect_err("the kit has to fail here");
    panic
        .downcast_ref::<String>()
        .cloned()
        .expect("a message with arguments")
}

/// Handles windows of records that allocate `per_record` times each, and one more time for the
/// window itself, which the kit does not count.
fn windows(per_record: usize, allowed: usize) {
    windows_do_not_allocate_per_record(GLOBAL, "test windows", allowed, |records| {
        let numbers = vec![1_u64; records];
        move || {
            for number in &numbers {
                for _ in 0..per_record {
                    drop(std::hint::black_box(Box::new(*number)));
                }
            }
            drop(std::hint::black_box(Vec::<u8>::with_capacity(64)));
        }
    });
}

/// The windows of [`windows`], while another thread allocates during the first measurement of the
/// sizes that `disturbed` picks, as the thread of the test harness may.
fn disturbed_windows(per_record: usize, allowed: usize, disturbed: fn(usize) -> bool) {
    let (small, large) = (Cell::new(false), Cell::new(false));
    windows_do_not_allocate_per_record(GLOBAL, "disturbed windows", allowed, |records| {
        let measured = if records == 1_000 { &small } else { &large };
        let disturb = !measured.replace(true) && disturbed(records);
        move || {
            for _ in 0..records * per_record {
                drop(std::hint::black_box(Box::new(1_u64)));
            }
            if disturb {
                thread::scope(|scope| {
                    scope.spawn(|| {
                        for _ in 0..4 {
                            drop(std::hint::black_box(Box::new(1_u64)));
                        }
                    });
                });
            }
        }
    });
}

/// A check that counts records, and makes `allocations` of its own for each one.
struct Counter {
    seen: u32,
    allocations: usize,
    status: Status,
}

impl Check for Counter {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        for _ in 0..self.allocations {
            drop(std::hint::black_box(Box::new(observation.position)));
        }
        self.seen += 1;
        RecordVerdict::Pass
    }

    fn finish(&mut self) -> Outcome {
        Outcome {
            status: self.status,
            severity: Severity::Info,
            observed: Some(f64::from(std::mem::take(&mut self.seen))),
            threshold: None,
            message: "counted".to_string(),
            details: serde_json::Map::new(),
        }
    }
}

/// A [`Counter`], and what the kit may expect of it.
struct Fixture {
    check: fn() -> Counter,
    allowed: usize,
}

impl CheckFixture for Fixture {
    fn check(&self) -> Result<Box<dyn Check>, Error> {
        Ok(Box::new((self.check)()))
    }

    fn values(&self, count: usize) -> Vec<Value<'_>> {
        vec![Value::Number(1.0); count]
    }

    fn allocations_per_record(&self) -> usize {
        self.allowed
    }
}

/// A check that allocates `allocations` times for each record, and passes its windows.
fn counter(allocations: usize) -> Counter {
    Counter {
        seen: 0,
        allocations,
        status: Status::Passed,
    }
}

#[test]
fn the_kit_finds_the_allocations_that_grow_with_the_records() {
    // What a window costs does not count, only what a record costs.
    windows(0, 0);
    let message = failure(|| windows(1, 0));
    assert!(
        message.contains("1.00 for each of the 15000 records more"),
        "{message}"
    );
    assert!(message.contains("test windows"), "{message}");

    // An exception is exact: more or less than it says fails.
    windows(2, 2);
    assert!(failure(|| windows(2, 1)).contains("the allowance is 1"));
    assert!(failure(|| windows(2, 3)).contains("lower the allowance"));

    // What another thread allocates meanwhile is left out, whichever count it is added to, and
    // hides nothing that a record costs.
    let sizes: [fn(usize) -> bool; 3] = [|n| n == 1_000, |n| n == 4_000, |_| true];
    for disturbed in sizes {
        disturbed_windows(0, 0, disturbed);
        disturbed_windows(2, 2, disturbed);
        let message = failure(|| disturbed_windows(1, 0, disturbed));
        assert!(
            message.contains("made 5000 allocations") && message.contains("made 20000,"),
            "{message}"
        );
        assert!(failure(|| disturbed_windows(2, 1, disturbed)).contains("the allowance is 1"));
        assert!(failure(|| disturbed_windows(2, 3, disturbed)).contains("lower the allowance"));
    }

    // An allocator that is not the global one counts nothing.
    let idle = StatsAlloc::system();
    let message = failure(|| windows_do_not_allocate_per_record(&idle, "idle", 0, |_| || {}));
    assert!(message.contains("does not count"), "{message}");

    // The same for a check: the kit gives it every record of every window.
    let fixture = |check, allowed| Fixture { check, allowed };
    check_does_not_allocate_per_record(GLOBAL, &fixture(|| counter(0), 0));
    let message =
        failure(|| check_does_not_allocate_per_record(GLOBAL, &fixture(|| counter(1), 0)));
    assert!(
        message.contains("1.00 for each of the 15000 records more"),
        "{message}"
    );
    check_does_not_allocate_per_record(GLOBAL, &fixture(|| counter(1), 1));

    // A window that does not pass says little about a stream that does.
    let failing = || Counter {
        status: Status::Failed,
        ..counter(0)
    };
    let message = failure(|| check_does_not_allocate_per_record(GLOBAL, &fixture(failing, 0)));
    assert!(message.contains("did not pass"), "{message}");
}
