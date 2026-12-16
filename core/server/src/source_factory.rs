// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Builds the source for a pipeline and spawns its task.

use dqstream_ingestion::{KafkaSource, KafkaSourceConfig};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::{config::PipelineConfig, pipeline::PipelineRunner};

pub fn spawn_pipeline(
    pipeline_config: PipelineConfig,
    cancel_token: CancellationToken,
) -> Option<(String, JoinHandle<Result<(), dqstream_common::DqsError>>)> {
    let name = pipeline_config.name.clone();

    match pipeline_config.source.kind.as_str() {
        "kafka" => {
            let kafka_cfg = KafkaSourceConfig {
                brokers: pipeline_config.source.connection.clone(),
                topic: pipeline_config.source.topic.clone(),
                group_id: pipeline_config.source.group_id.clone(),
            };

            let source = match KafkaSource::new(kafka_cfg) {
                Ok(s) => s,
                Err(e) => {
                    error!(pipeline = %name, error = %e,
                           "Failed to create Kafka source — pipeline skipped");
                    return None;
                }
            };

            info!(pipeline = %name, "Spawning Kafka pipeline");

            let runner = PipelineRunner::new(pipeline_config, source, cancel_token);

            let handle = tokio::spawn(async move { runner.run().await });
            Some((name, handle))
        }

        other => {
            // Config validation in bootstrap::load_pipelines() rejects unsupported source
            // kinds before any pipeline is spawned, so this arm should be unreachable.
            // If it is reached, treat it as a programming error rather than a silent skip.
            error!(pipeline = %name, kind = %other,
                   "Unsupported source kind reached factory — this is a bug; \
                    update SUPPORTED_SOURCE_KINDS in config.rs");
            None
        }
    }
}
