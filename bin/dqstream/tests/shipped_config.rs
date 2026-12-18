// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The pipeline file in the repository works with the providers of the binary.

use dqstream_provider_kafka::KafkaProvider;
use dqstream_provider_standard::StandardProvider;
use dqstream_server::{Engine, config::PipelinesFile};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn every_pipeline_in_the_shipped_file_can_be_built() {
    let file: PipelinesFile =
        yaml_serde::from_str(include_str!("../../../pipelines.yaml")).expect("a pipeline file");
    let engine = Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        .build()
        .expect("an engine");

    // Cancelled from the start: the pipelines are built, and stop before reading anything.
    let cancel = CancellationToken::new();
    cancel.cancel();
    let running = engine.start(&file, &cancel).expect("a valid file");

    assert_eq!(running.len(), file.pipelines.len());
    for (name, handle) in running {
        assert!(handle.await.expect("no panic").is_ok(), "{name}");
    }
}
