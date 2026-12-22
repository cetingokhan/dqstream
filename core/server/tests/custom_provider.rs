// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A provider written against the public API only, as a third party would write it.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use dqstream_sdk::{
    BoxFuture, Check, CheckResult, Error, Flow, Observation, Outcome, Output, Provider, Record,
    RecordHandler, RecordVerdict, Registry, Severity, Source, Status, Value,
};
use dqstream_server::{Engine, config::PipelinesFile};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

/// What the test can see of the source and the output it gets the engine to create.
#[derive(Clone, Default)]
struct Memory {
    read: Arc<AtomicUsize>,
    stored: Arc<Mutex<Vec<CheckResult>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemorySettings {
    records: usize,
}

impl Provider for Memory {
    fn name(&self) -> &'static str {
        "memory"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_check("all_missing", |_| Ok(Box::new(AllMissing::default())))?;
        let stored = self.clone();
        registry.add_output("memory", move |_| Ok(Box::new(stored.clone())))?;
        let read = self.clone();
        registry.add_source("memory", move |settings| {
            let settings: MemorySettings = settings.parse()?;
            Ok(Box::new(MemorySource {
                left: settings.records,
                next: 0,
                read: read.clone(),
            }))
        })
    }
}

impl Output for Memory {
    fn publish<'a>(&'a mut self, results: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        self.stored
            .lock()
            .expect("no poisoned lock")
            .extend_from_slice(results);
        Box::pin(async { Ok(()) })
    }
}

struct MemorySource {
    left: usize,
    next: u128,
    read: Memory,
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
            if self.left == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let mut count = 0;
            while count < self.left.min(max) {
                if handler.record(Record::new(0, self.next, Some(b"{}"))) == Flow::Stop {
                    // `next` still names the record, so the next poll starts with it.
                    break;
                }
                self.next += 1;
                count += 1;
            }
            self.left -= count;
            self.read.read.fetch_add(count, Ordering::SeqCst);
            Ok(count)
        })
    }

    fn commit<'a>(&'a mut self, _positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

/// The check of this test provider: passes if every record has the field.
#[derive(Default)]
struct AllMissing {
    present: u64,
}

impl Check for AllMissing {
    fn observe(&mut self, observation: Observation<'_>) -> RecordVerdict {
        self.present += u64::from(observation.value != Value::Missing);
        RecordVerdict::Pass
    }

    fn finish(&mut self) -> Outcome {
        let present = std::mem::take(&mut self.present);
        Outcome {
            status: if present == 0 {
                Status::Passed
            } else {
                Status::Failed
            },
            severity: Severity::Info,
            observed: None,
            threshold: None,
            message: String::new(),
            details: serde_json::Map::new(),
        }
    }
}

fn file(source: &str) -> PipelinesFile {
    let yaml = format!(
        "version: 1\npipelines:\n  - name: p\n    source: {source}\n    sinks: [{{ kind: memory }}]\n    processing: {{ window_size: 10 }}\n    targets:\n      - {{ field: a, extract: {{ mode: json_root, rule: $.a }}, checks: [{{ kind: all_missing }}] }}\n"
    );
    yaml_serde::from_str(&yaml).expect("a pipeline file")
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_a_pipeline_on_a_source_it_did_not_know() {
    let memory = Memory::default();
    let engine = Engine::builder()
        .provider(&memory)
        .build()
        .expect("an engine");
    let cancel = CancellationToken::new();

    let running = engine
        .start(&file("{ kind: memory, records: 2500 }"), &cancel)
        .expect("the pipeline starts");
    tokio::time::timeout(Duration::from_secs(30), async {
        while memory.read.load(Ordering::SeqCst) < 2500 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every record is read");

    cancel.cancel();
    for (name, handle) in running {
        assert!(handle.await.expect("no panic").is_ok(), "{name}");
    }

    // 250 full windows of 10 records, one result each.
    let stored = memory.stored.lock().expect("no poisoned lock");
    assert_eq!(stored.len(), 250);
    let last = stored.last().expect("a result");
    assert_eq!(
        (
            last.window.first_position,
            last.window.last_position,
            last.status
        ),
        (2490, 2499, Status::Passed)
    );
}

#[tokio::test]
async fn refuses_to_start_with_an_unknown_kind_or_setting() {
    let engine = Engine::builder()
        .provider(&Memory::default())
        .build()
        .expect("an engine");
    let cancel = CancellationToken::new();

    for (source, expected) in [
        ("{ kind: carrier_pigeon }", "carrier_pigeon"),
        ("{ kind: memory, records: 1, colour: red }", "source: "),
    ] {
        let error = engine
            .start(&file(source), &cancel)
            .map(|_| ())
            .expect_err("a refusal")
            .to_string();
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn a_refused_check_is_named_with_its_field() {
    let engine = Engine::builder()
        .provider(&Memory::default())
        .build()
        .expect("an engine");
    let mut file = file("{ kind: memory, records: 1 }");
    file.pipelines[0].targets[0].checks[0].kind = "magic".into();

    let error = engine
        .start(&file, &CancellationToken::new())
        .map(|_| ())
        .expect_err("a refusal")
        .to_string();

    assert!(error.contains("field 'a', check 'magic'"), "{error}");
}

#[test]
fn refuses_two_providers_offering_the_same_kind() {
    let built = Engine::builder()
        .provider(&Memory::default())
        .provider(&Memory::default())
        .build();
    assert!(built.is_err());
}
