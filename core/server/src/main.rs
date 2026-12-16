// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The `dqstream` binary.

use anyhow::Result;
use dqstream_server::{bootstrap, source_factory};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    // A .env file is optional; load it before logging so it can set RUST_LOG.
    let dotenv = dotenvy::dotenv().ok();

    bootstrap::init_logging();
    if let Some(path) = dotenv {
        info!(path = %path.display(), "Loaded .env file");
    }

    info!("dqstream engine starting...");

    let config = bootstrap::load_config()?;
    info!(?config, "Global configuration ready");

    let pipelines_file = bootstrap::load_pipelines(&config.pipelines_path)?;

    // Cancelling this token stops every pipeline.
    let cancel_token = CancellationToken::new();

    let mut handles = Vec::new();
    for pipeline_config in pipelines_file.pipelines {
        if let Some((name, handle)) =
            source_factory::spawn_pipeline(pipeline_config, cancel_token.child_token())
        {
            handles.push((name, handle));
        }
    }

    if handles.is_empty() {
        error!("No pipelines could be started — exiting");
        return Ok(());
    }

    info!(pipelines = handles.len(), "All pipelines started");

    shutdown_signal().await?;
    info!("Shutdown signal received, cancelling all pipelines...");
    cancel_token.cancel();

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

/// Resolves on Ctrl+C, or on `SIGTERM`, which container runtimes send to stop a process.
#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

/// Resolves on Ctrl+C.
#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}
