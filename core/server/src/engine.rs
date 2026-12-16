// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Assembles the providers, starts the pipelines and runs until told to stop.

use std::process::ExitCode;

use dqstream_sdk::{Error, Provider, Registry, Settings, Source};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::{
    bootstrap,
    config::{PipelineConfig, PipelinesFile},
    pipeline::PipelineRunner,
};

/// Collects the providers of a DQStream binary.
#[derive(Debug, Default)]
pub struct EngineBuilder {
    registry: Registry,
    /// The first registration that failed; reported when the engine is built.
    error: Option<Error>,
}

impl EngineBuilder {
    /// Adds everything `provider` offers.
    #[must_use]
    pub fn provider(mut self, provider: &dyn Provider) -> Self {
        if let Err(e) = provider.register(&mut self.registry) {
            self.error.get_or_insert(Error::Config(format!(
                "provider '{}': {e}",
                provider.name()
            )));
        }
        self
    }

    /// Finishes the list of providers.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if two providers offer the same kind.
    pub fn build(self) -> Result<Engine, Error> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(Engine {
                registry: self.registry,
            }),
        }
    }

    /// Runs the engine as a program: reads the configuration, starts the pipelines and waits
    /// for Ctrl+C or `SIGTERM`.
    pub fn run(self) -> ExitCode {
        // A .env file is optional; load it before logging so it can set RUST_LOG.
        let dotenv = dotenvy::dotenv().ok();
        bootstrap::init_logging();
        if let Some(path) = dotenv {
            info!(path = %path.display(), "Loaded .env file");
        }

        let outcome = tokio::runtime::Runtime::new()
            .map_err(|e| Error::Permanent(format!("cannot start the async runtime: {e}")))
            .and_then(|runtime| runtime.block_on(async { self.build()?.run_until_signal().await }));

        match outcome {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                error!(error = %e, "dqstream stopped");
                eprintln!("Error: {e}");
                ExitCode::FAILURE
            }
        }
    }
}

/// A running or startable set of providers.
#[derive(Debug)]
pub struct Engine {
    registry: Registry,
}

/// A started pipeline: its name and the task that runs it.
pub type Running = (String, JoinHandle<Result<(), Error>>);

impl Engine {
    #[must_use]
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }

    /// Creates every source, then starts one task per pipeline on the current Tokio runtime.
    ///
    /// A pipeline whose source cannot be reached is skipped and logged.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] without starting anything if a pipeline has an unknown source
    /// kind or invalid settings.
    pub fn start(
        &self,
        file: PipelinesFile,
        cancel: &CancellationToken,
    ) -> Result<Vec<Running>, Error> {
        let mut sources = Vec::new();
        for pipeline in file.pipelines {
            match self.source_of(&pipeline) {
                Ok(source) => sources.push((pipeline, source)),
                Err(Error::Config(e)) => {
                    return Err(Error::Config(format!("Pipeline '{}': {e}", pipeline.name)));
                }
                Err(e) => {
                    error!(pipeline = %pipeline.name, error = %e,
                           "Failed to create the source — pipeline skipped");
                }
            }
        }

        Ok(sources
            .into_iter()
            .map(|(pipeline, source)| {
                let name = pipeline.name.clone();
                info!(pipeline = %name, kind = %pipeline.source.kind, "Spawning pipeline");
                let mut runner = PipelineRunner::new(pipeline, source, cancel.child_token());
                (name, tokio::spawn(async move { runner.run().await }))
            })
            .collect())
    }

    fn source_of(&self, pipeline: &PipelineConfig) -> Result<Box<dyn Source>, Error> {
        let settings = serde_json::to_value(&pipeline.source.settings)
            .map_err(|e| Error::Config(format!("source settings: {e}")))?;
        self.registry
            .create_source(&pipeline.source.kind, &Settings::new(settings))
    }

    async fn run_until_signal(&self) -> Result<(), Error> {
        info!("dqstream engine starting...");

        let config = bootstrap::load_config()?;
        info!(?config, "Global configuration ready");
        let file = bootstrap::load_pipelines(&config.pipelines_path)?;

        // Cancelling this token stops every pipeline.
        let cancel = CancellationToken::new();
        let running = self.start(file, &cancel)?;

        if running.is_empty() {
            error!("No pipelines could be started — exiting");
            return Ok(());
        }
        info!(pipelines = running.len(), "All pipelines started");

        shutdown_signal()
            .await
            .map_err(|e| Error::Permanent(format!("cannot listen for signals: {e}")))?;
        info!("Shutdown signal received, cancelling all pipelines...");
        cancel.cancel();

        for (name, handle) in running {
            match handle.await {
                Ok(Ok(())) => info!(pipeline = %name, "Pipeline exited cleanly"),
                Ok(Err(e)) => error!(pipeline = %name, error = %e, "Pipeline exited with error"),
                Err(e) => error!(pipeline = %name, error = %e, "Pipeline task panicked"),
            }
        }

        info!("dqstream engine shut down.");
        Ok(())
    }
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
