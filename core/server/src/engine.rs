// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Assembles the providers, starts the pipelines and runs until told to stop.

use std::{process::ExitCode, sync::Arc};

use dqstream_processor::{CheckSpec, Processor, TargetSpec, WindowLimits, parse_duration};
use dqstream_sdk::{Error, Output, Provider, Registry, Settings, Source};
use tokio::task::{JoinError, JoinHandle, JoinSet};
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
    /// What the providers added so far offer.
    registry: Registry,
    /// The first registration that failed; reported when the engine is built.
    error: Option<Error>,
}

impl EngineBuilder {
    /// Adds everything `provider` offers.
    ///
    /// # Arguments
    ///
    /// * `provider` - registers its kinds; a failure is reported by [`EngineBuilder::build`].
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
    /// What the compiled-in providers offer.
    registry: Arc<Registry>,
}

/// The parts of one pipeline.
struct Parts {
    /// Name of the pipeline.
    name: String,
    /// Where the records come from.
    source: Box<dyn Source>,
    /// Where the results go.
    output: Box<dyn Output>,
    /// Windows and checks of the pipeline.
    processor: Processor,
}

/// A started pipeline: its name and the task that runs it.
pub type Running = (String, JoinHandle<Result<(), Error>>);

impl Engine {
    /// Starts an engine without any provider.
    #[must_use]
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }

    /// Builds every pipeline, then starts one task for each on the current Tokio runtime.
    ///
    /// A pipeline whose broker client cannot be created is skipped and logged.
    ///
    /// # Arguments
    ///
    /// * `file` - the pipelines to build.
    /// * `cancel` - cancel it to stop every pipeline that was started.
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

    /// Builds the source, output and checks of one configured pipeline, without starting it.
    ///
    /// # Arguments
    ///
    /// * `config` - one pipeline of the pipeline file.
    fn assemble(&self, config: &PipelineConfig) -> Result<Parts, Error> {
        let source = self
            .registry
            .create_source(&config.source.kind, &settings(&config.source.settings)?)
            .map_err(|e| within("source", e))?;
        let output = self
            .registry
            .create_output(&config.sink.kind, &settings(&config.sink.settings)?)
            .map_err(|e| within("sink", e))?;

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
                let name = entry.name.clone().unwrap_or_else(|| entry.kind.clone());
                let place = format!("field '{}', check '{name}'", target.field);
                checks.push(CheckSpec {
                    name,
                    kind: entry.kind.clone(),
                    build: Box::new(move || {
                        registry
                            .create_check(&kind, &own)
                            .map_err(|e| within(&place, e))
                    }),
                });
            }
            targets.push(TargetSpec {
                field: target.field.clone(),
                path: target.extract.rule.clone(),
                checks,
            });
        }

        let duration = |key: &str, text: &Option<String>| {
            text.as_deref()
                .map(parse_duration)
                .transpose()
                .map_err(|e| within(key, e))
        };
        let processing = &config.processing;
        let limits = WindowLimits {
            records: processing.window_size,
            duration: duration("window_duration", &processing.window_duration)?,
            idle: duration("idle_timeout", &processing.idle_timeout)?,
        };
        let processor = Processor::new(&config.name, source.stream(), limits, targets)?;
        Ok(Parts {
            name: config.name.clone(),
            source,
            output,
            processor,
        })
    }

    /// Reads the configuration and runs the pipelines until Ctrl+C or `SIGTERM`.
    async fn run_until_signal(&self) -> Result<(), Error> {
        info!("dqstream engine starting...");

        let config = bootstrap::load_config()?;
        info!(?config, "Global configuration ready");
        let file = bootstrap::load_pipelines(&config.pipelines_path)?;

        // Cancelling this token stops every pipeline.
        let cancel = CancellationToken::new();
        let running = self.start(&file, &cancel)?;

        info!(pipelines = running.len(), "Pipelines started");

        supervise(running, &cancel, shutdown_signal()).await?;

        info!("dqstream engine shut down.");
        Ok(())
    }
}

/// Waits for `shutdown`, then stops the pipelines.
///
/// A pipeline that stops by itself does not stop the others, but once none is left there is
/// nothing to wait for, and the process has to fail so that its supervisor notices.
///
/// # Arguments
///
/// * `running` - the started pipelines.
/// * `cancel` - cancelled when `shutdown` resolves, to stop the pipelines.
/// * `shutdown` - resolves when the process is told to stop.
async fn supervise(
    running: Vec<Running>,
    cancel: &CancellationToken,
    shutdown: impl Future<Output = std::io::Result<()>>,
) -> Result<(), Error> {
    let mut pipelines = JoinSet::new();
    for (name, handle) in running {
        pipelines.spawn(async move { (name, handle.await) });
    }

    tokio::pin!(shutdown);
    while !pipelines.is_empty() {
        tokio::select! {
            signal = &mut shutdown => {
                signal.map_err(|e| Error::Permanent(format!("cannot listen for signals: {e}")))?;
                info!("Shutdown signal received, cancelling all pipelines...");
                cancel.cancel();
                while let Some(ended) = pipelines.join_next().await {
                    report(ended);
                }
                return Ok(());
            }
            Some(ended) = pipelines.join_next() => report(ended),
        }
    }
    Err(Error::Permanent("no pipeline is left running".into()))
}

/// A pipeline's name and how its task ended.
type Ended = (String, Result<Result<(), Error>, JoinError>);

/// Logs how a pipeline ended.
///
/// # Arguments
///
/// * `ended` - the pipeline and how it ended, or why it could not be awaited.
fn report(ended: Result<Ended, JoinError>) {
    match ended {
        Ok((name, Ok(Ok(())))) => info!(pipeline = %name, "Pipeline exited cleanly"),
        Ok((name, Ok(Err(e)))) => {
            error!(pipeline = %name, error = %e, "Pipeline exited with error");
        }
        Ok((name, Err(e))) => error!(pipeline = %name, error = %e, "Pipeline task panicked"),
        Err(e) => error!(error = %e, "Cannot wait for a pipeline"),
    }
}

/// Says where in a pipeline a refused setting is.
///
/// # Arguments
///
/// * `place` - what was being built, such as `source`.
/// * `error` - only a configuration error gets the place added.
fn within(place: &str, error: Error) -> Error {
    match error {
        Error::Config(message) => Error::Config(format!("{place}: {message}")),
        other => other,
    }
}

/// Hands settings to a provider in a form that does not depend on the file format.
///
/// # Arguments
///
/// * `value` - the settings as read from the pipeline file.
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

#[cfg(test)]
mod tests {
    use std::future::pending;

    use dqstream_sdk::Error;
    use tokio::sync::oneshot;
    use tokio_util::sync::CancellationToken;

    use super::{Running, supervise};

    fn failing(name: &str) -> Running {
        let task = tokio::spawn(async { Err(Error::Permanent("broken".into())) });
        (name.into(), task)
    }

    #[tokio::test]
    async fn fails_when_no_pipeline_is_left() {
        for running in [Vec::new(), vec![failing("a"), failing("b")]] {
            let outcome = supervise(running, &CancellationToken::new(), pending()).await;
            assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        }
    }

    #[tokio::test]
    async fn keeps_running_while_one_pipeline_does() {
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let healthy = tokio::spawn(async move {
            stop.cancelled().await;
            Ok(())
        });
        let (signal, received) = oneshot::channel::<()>();
        let (failed, has_failed) = oneshot::channel::<()>();
        let broken = tokio::spawn(async move {
            let _ = failed.send(());
            Err(Error::Permanent("broken".into()))
        });
        let running = vec![("broken".into(), broken), ("healthy".into(), healthy)];

        // The signal comes only after one pipeline has already stopped.
        tokio::spawn(async move {
            let _ = has_failed.await;
            let _ = signal.send(());
        });
        let outcome = supervise(running, &cancel, async {
            received.await.map_err(std::io::Error::other)
        })
        .await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(cancel.is_cancelled());
    }
}
