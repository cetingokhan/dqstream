// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Assembles the providers, starts the pipelines and runs until told to stop.

use std::{process::ExitCode, sync::Arc};

use dqstream_processor::{CheckSpec, Processor, TargetSpec};
use dqstream_sdk::{Error, Output, Provider, Registry, Settings, Source};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::{
    bootstrap,
    config::{ExtractMode, PipelineConfig, PipelinesFile},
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
                registry: Arc::new(self.registry),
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
    registry: Arc<Registry>,
}

/// The parts of one pipeline.
struct Parts {
    name: String,
    source: Box<dyn Source>,
    output: Box<dyn Output>,
    processor: Processor,
}

/// A started pipeline: its name and the task that runs it.
pub type Running = (String, JoinHandle<Result<(), Error>>);

impl Engine {
    #[must_use]
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }

    /// Builds every pipeline, then starts one task for each on the current Tokio runtime.
    ///
    /// A pipeline whose broker client cannot be created is skipped and logged.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] without starting anything if a pipeline names a kind that no
    /// provider offers, has settings that are refused or a rule that cannot be followed.
    pub fn start(
        &self,
        file: &PipelinesFile,
        cancel: &CancellationToken,
    ) -> Result<Vec<Running>, Error> {
        let mut pipelines = Vec::new();
        for config in &file.pipelines {
            match self.assemble(config) {
                Ok(parts) => pipelines.push(parts),
                Err(Error::Config(e)) => {
                    return Err(Error::Config(format!("Pipeline '{}': {e}", config.name)));
                }
                Err(e) => {
                    error!(pipeline = %config.name, error = %e,
                           "Failed to create the pipeline — skipped");
                }
            }
        }

        Ok(pipelines
            .into_iter()
            .map(|parts| {
                let name = parts.name.clone();
                info!(pipeline = %name, "Spawning pipeline");
                let mut runner = PipelineRunner::new(
                    parts.name,
                    parts.source,
                    parts.output,
                    parts.processor,
                    cancel.child_token(),
                );
                (name, tokio::spawn(async move { runner.run().await }))
            })
            .collect())
    }

    fn assemble(&self, config: &PipelineConfig) -> Result<Parts, Error> {
        let source = self
            .registry
            .create_source(&config.source.kind, &settings(&config.source.settings)?)?;
        let output = self
            .registry
            .create_output(&config.sink.kind, &settings(&config.sink.settings)?)?;

        let mut targets = Vec::new();
        for target in &config.targets {
            if !matches!(target.extract.mode, ExtractMode::JsonRoot) {
                return Err(Error::Config(format!(
                    "field '{}': only the json_root extract mode is supported",
                    target.field
                )));
            }
            let mut checks = Vec::new();
            for entry in &target.checks {
                let registry = Arc::clone(&self.registry);
                let kind = entry.kind.clone();
                let own = settings(&entry.config)?;
                checks.push(CheckSpec {
                    name: entry.name.clone().unwrap_or_else(|| entry.kind.clone()),
                    kind: entry.kind.clone(),
                    build: Box::new(move || registry.create_check(&kind, &own)),
                });
            }
            targets.push(TargetSpec {
                field: target.field.clone(),
                path: target.extract.rule.clone(),
                checks,
            });
        }

        let window_size = u64::try_from(config.processing.window_size)
            .map_err(|e| Error::Config(format!("window_size: {e}")))?;
        let processor = Processor::new(&config.name, source.stream(), window_size, targets)?;
        Ok(Parts {
            name: config.name.clone(),
            source,
            output,
            processor,
        })
    }

    async fn run_until_signal(&self) -> Result<(), Error> {
        info!("dqstream engine starting...");

        let config = bootstrap::load_config()?;
        info!(?config, "Global configuration ready");
        let file = bootstrap::load_pipelines(&config.pipelines_path)?;

        // Cancelling this token stops every pipeline.
        let cancel = CancellationToken::new();
        let running = self.start(&file, &cancel)?;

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

/// Hands settings to a provider in a form that does not depend on the file format.
fn settings(value: &impl serde::Serialize) -> Result<Settings, Error> {
    serde_json::to_value(value)
        .map(Settings::new)
        .map_err(|e| Error::Config(format!("settings: {e}")))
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
