// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use std::sync::Arc;

use dqstream_common::{Check, CheckResult, DqsError};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::config::PipelineConfig;

/// A target field paired with its built check instances.
pub struct TargetChecks {
    pub field: String,
    pub checks: Vec<Arc<dyn Check>>,
}

/// Runs a single pipeline's consume → process → check → publish loop.
pub struct PipelineRunner {
    pub config: PipelineConfig,
    pub targets: Vec<TargetChecks>,
    pub cancel_token: CancellationToken,
}

impl PipelineRunner {
    pub fn new(
        config: PipelineConfig,
        targets: Vec<TargetChecks>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            config,
            targets,
            cancel_token,
        }
    }

    /// Main pipeline loop.
    ///
    /// Runs until the cancellation token is triggered (graceful shutdown).
    /// Each iteration:
    ///   1. Fetch a batch from the source.
    ///   2. Extract target fields via YAML rules and convert to columnar format.
    ///   3. Run all checks concurrently (spawn_blocking).
    ///   4. Publish aggregated results to the sink.
    pub async fn run(&self) -> Result<(), DqsError> {
        let name = &self.config.name;
        info!(pipeline = %name, "Pipeline started");

        // TODO: Construct Source and Sink from self.config.source / self.config.sink.
        // For now, simulate the loop structure without real broker connections.

        loop {
            tokio::select! {
                _ = self.cancel_token.cancelled() => {
                    info!(pipeline = %name, "Shutdown signal received, stopping pipeline");
                    break;
                }
                // In the real implementation this arm awaits source.fetch_batch().
                // For now we yield to demonstrate the loop + cancellation structure.
                _ = tokio::task::yield_now() => {
                    // TODO: Replace with actual fetch_batch call.
                    // let messages = source.fetch_batch(self.config.processing.batch_size).await?;
                    // if messages.is_empty() { continue; }

                    // TODO: Convert stage (extract + normalize + columnar transform).
                    // for target in &self.config.targets {
                    //     // Apply target.extract.mode and target.extract.rule
                    // }
                    // TODO: Convert extracted values to Arrow (processor crate).
                    // let batch_summary = processor::process(&messages)?;

                    // Run checks for every target field concurrently.
                    // let results = self.run_all_targets(&serde_json::Value::Null).await?;

                    // TODO: Publish results via sink.
                    // sink.publish(&results).await?;

                    // Placeholder: exit immediately since no real source exists yet.
                    break;
                }
            }
        }

        info!(pipeline = %name, "Pipeline stopped");
        Ok(())
    }

    /// Execute checks for **every** target field, running each target's checks
    /// in parallel using blocking threads.
    ///
    /// All targets are processed concurrently. Within each target, every check
    /// runs on its own OS thread via [`tokio::task::spawn_blocking`] since
    /// check logic is CPU-bound (Arrow math, statistical computations).
    #[allow(dead_code)]
    async fn run_all_targets(
        &self,
        batch: &serde_json::Value,
    ) -> Result<Vec<CheckResult>, DqsError> {
        let mut join_set = JoinSet::new();

        for target in &self.targets {
            let field = target.field.clone();
            for check in &target.checks {
                let check = Arc::clone(check);
                let batch = batch.clone();
                let field = field.clone();
                join_set.spawn_blocking(move || {
                    check.run(&batch).map(|results| {
                        results
                            .into_iter()
                            .map(|mut r| {
                                // Tag each result with the target field.
                                r.details["target_field"] =
                                    serde_json::Value::String(field.clone());
                                r
                            })
                            .collect::<Vec<_>>()
                    })
                });
            }
        }

        let mut all_results: Vec<CheckResult> = Vec::new();

        while let Some(join_result) = join_set.join_next().await {
            match join_result {
                Ok(Ok(results)) => all_results.extend(results),
                Ok(Err(e)) => {
                    warn!(error = %e, "Check returned an error");
                }
                Err(e) => {
                    error!(error = %e, "Check task panicked");
                }
            }
        }

        Ok(all_results)
    }
}
