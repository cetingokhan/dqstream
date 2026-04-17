// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use anyhow::Result;
use dqstream_server::{bootstrap, source_factory};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    // STEP 1: Load environment variables from .env file
    if let Ok(path) = dotenvy::dotenv() {
        println!("Loaded .env from: {}", path.display());
    }

    // STEP 2: Initialize logging (early, before config)
    bootstrap::init_logging();

    info!("dqstream engine starting...");

    // STEP 3: Load global configuration (config.toml + env vars)
    let config = bootstrap::load_config()?;
    info!(?config, "Global configuration ready");

    // STEP 4: Load pipeline definitions from YAML
    let pipelines_file = bootstrap::load_pipelines(&config.pipelines_path)?;

    // STEP 5: Initialize storage directories
    // TODO: Create RocksDB data directory if needed

    // STEP 6: Create a shared cancellation token for graceful shutdown
    let cancel_token = CancellationToken::new();

    // STEP 7: Spawn each pipeline as a concurrent tokio task
    let mut handles = Vec::new();

   for pipeline_config in pipelines_file.pipelines {
        if let Some((name, handle)) = source_factory::spawn_pipeline(
            pipeline_config,
            cancel_token.child_token(),
        ) {
            handles.push((name, handle));
        }
    }

    if handles.is_empty() {
        error!("No pipelines could be started — exiting");
        return Ok(());
    }

    info!(pipelines = handles.len(), "All pipelines started");

    // STEP 8: Wait for shutdown signal (Ctrl+C)
    tokio::signal::ctrl_c()
        .await
        .expect("Failed to listen for Ctrl+C");
    info!("Shutdown signal received, cancelling all pipelines...");
    cancel_token.cancel();

    // STEP 9: Await all pipeline tasks and log their exit status
    for (name, handle) in handles {
        match handle.await {
            Ok(Ok(())) => info!(pipeline = %name, "Pipeline exited cleanly"),
            Ok(Err(e)) => error!(pipeline = %name, error = %e, "Pipeline exited with error"),
            Err(e) => error!(pipeline = %name, error = %e, "Pipeline task panicked"),
        }
    }

    info!("dqstream engine shut down.");
    Ok(())
}
