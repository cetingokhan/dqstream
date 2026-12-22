// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `multiple_of` allocates nothing for each record. The only test of this file, because it
//! counts the allocations of the whole process.

use std::alloc::System;

use dqstream_example_custom_build::{MultipleOf, MultipleOfSettings};
use dqstream_sdk::{
    Check, Error, Value,
    conformance::{CheckFixture, check_does_not_allocate_per_record},
};
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// Prices in cents, one in 20 of them out of step and one in 20 missing.
struct Prices;

impl CheckFixture for Prices {
    fn check(&self) -> Result<Box<dyn Check>, Error> {
        let settings = MultipleOfSettings {
            step: 5,
            max_ratio: 0.1,
        };
        Ok(Box::new(MultipleOf::new(&settings)?))
    }

    fn values(&self, count: usize) -> Vec<Value<'_>> {
        (0_i128..)
            .take(count)
            .map(|n| match n % 20 {
                0 => Value::Integer(5 * n + 1),
                1 => Value::Missing,
                _ => Value::Integer(5 * n),
            })
            .collect()
    }
}

#[test]
fn observe_does_not_allocate_per_record() {
    check_does_not_allocate_per_record(GLOBAL, &Prices);
}
