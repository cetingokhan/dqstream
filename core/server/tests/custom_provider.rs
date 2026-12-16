// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A provider written against the public API only, as a third party would write it.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use dqstream_sdk::{BoxFuture, Error, Provider, Record, RecordHandler, Registry, Source};
use dqstream_server::{Engine, config::PipelinesFile};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

/// Records read, shared between the test and the source it creates.
#[derive(Clone, Default)]
struct Memory(Arc<AtomicUsize>);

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
        let read = self.clone();
        registry.add_source("memory", move |settings| {
            let settings: MemorySettings = settings.parse()?;
            Ok(Box::new(MemorySource {
                left: settings.records,
                read: read.clone(),
            }))
        })
    }
}

struct MemorySource {
    left: usize,
    read: Memory,
}

impl Source for MemorySource {
    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            if self.left == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let count = self.left.min(max);
            for position in 0..count {
                handler.record(Record {
                    lane: 0,
                    position: position as u128,
                    timestamp_ms: None,
                    payload: b"{}",
                });
            }
            self.left -= count;
            self.read.0.fetch_add(count, Ordering::SeqCst);
            Ok(count)
        })
    }

    fn commit(&mut self, _lane: u32, _position: u128) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

fn file(source: &str) -> PipelinesFile {
    let yaml = format!(
        "version: 1\npipelines:\n  - name: p\n    source: {source}\n    sink: {{ kind: kafka, connection: c, topic: r }}\n    processing: {{ window_size: 10 }}\n    targets: []\n"
    );
    serde_yaml::from_str(&yaml).expect("a pipeline file")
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
        .start(file("{ kind: memory, records: 2500 }"), &cancel)
        .expect("the pipeline starts");
    tokio::time::timeout(Duration::from_secs(30), async {
        while memory.0.load(Ordering::SeqCst) < 2500 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every record is read");

    cancel.cancel();
    for (name, handle) in running {
        assert!(handle.await.expect("no panic").is_ok(), "{name}");
    }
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
        ("{ kind: memory, records: 1, colour: red }", "colour"),
    ] {
        let error = engine
            .start(file(source), &cancel)
            .map(|_| ())
            .expect_err("a refusal")
            .to_string();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn refuses_two_providers_offering_the_same_kind() {
    let built = Engine::builder()
        .provider(&Memory::default())
        .provider(&Memory::default())
        .build();
    assert!(built.is_err());
}
