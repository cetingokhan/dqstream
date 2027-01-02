// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Assembles the providers, starts the pipelines and runs until told to stop.

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU64,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use dqstream_processor::{
    CheckBuilder, Configured, Processor, RecordSpec, TargetSpec, WindowLimits, parse_duration,
};
use dqstream_sdk::{Error, Output, Provider, Registry, Settings, Source};
use oneyaml::Mapping;
use tokio::{
    net::TcpListener,
    task::{JoinError, JoinHandle, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::{
    bootstrap, budget,
    cli::{self, Arguments, Command},
    config::{
        AppConfig, CheckEntry, ExtractConfig, ExtractMode, PipelineConfig, PipelinesFile, Publish,
        Reads,
    },
    connections,
    extras::{Extra, Receiver},
    filter::Filtered,
    health::Health,
    metrics::{Metrics, Shape},
    pipeline::{MAX_BATCH, PipelineRunner},
    profile,
    state::{self, FileStateStore},
    variables::Variables,
};

/// How long a pipeline that stopped waits before it is started again: at first, and at most as the
/// wait doubles. One that ran for the longest wait begins with the first again.
const RESTART: (Duration, Duration) = (Duration::from_secs(10), Duration::from_secs(300));

/// Most workers of a pipeline. Each has clients and threads of its own, and all are made before the
/// memory budget is looked at, so a slip of the keyboard could take down every pipeline.
const MOST_WORKERS: usize = 256;

/// Collects the providers of a DQStream binary.
#[derive(Debug, Default)]
pub struct EngineBuilder {
    /// What the providers added so far offer.
    registry: Registry,
    /// Where `${NAME}` in the settings of a source, sink or notifier is looked up.
    variables: Variables,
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

    /// Looks up `${NAME}` in the settings of sources, sinks and notifiers with `lookup` instead of
    /// in the environment, for example to read a secret store.
    ///
    /// # Arguments
    ///
    /// * `lookup` - gives the value of a name, or `None` if there is none.
    #[must_use]
    pub fn variables(
        mut self,
        lookup: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.variables = Variables(Box::new(lookup));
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
                variables: self.variables,
            }),
        }
    }

    /// Runs the engine as a program, as the command line asks: by default it reads the
    /// configuration, starts the pipelines and waits for Ctrl+C or `SIGTERM`.
    pub fn run(self) -> ExitCode {
        let arguments = match cli::parse(std::env::args().skip(1)) {
            Ok(arguments) => arguments,
            Err(problem) => {
                eprintln!("error: {problem}\n\n{}", cli::USAGE);
                return ExitCode::from(2);
            }
        };
        match arguments.command {
            Command::Help => {
                println!("{}", cli::USAGE);
                return ExitCode::SUCCESS;
            }
            Command::Version => {
                println!("dqstream {}", env!("CARGO_PKG_VERSION"));
                return ExitCode::SUCCESS;
            }
            Command::Run | Command::Check | Command::Profile(_) => {}
        }

        // A .env file is optional; load it before logging so it can set RUST_LOG.
        let dotenv = dotenvy::dotenv().ok();
        bootstrap::init_logging();
        if let Some(path) = dotenv {
            info!(path = %path.display(), "Loaded .env file");
        }

        let outcome = tokio::runtime::Runtime::new()
            .map_err(|e| Error::Permanent(format!("cannot start the async runtime: {e}")))
            .and_then(|runtime| runtime.block_on(async { self.build()?.obey(&arguments).await }));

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
    /// Where `${NAME}` in the settings of a source, sink or notifier is looked up.
    variables: Variables,
}

/// The parts of one pipeline.
struct Parts {
    /// Name of the pipeline.
    name: String,
    /// For each worker, where its records come from and its windows and checks. At least one.
    workers: Vec<(Box<dyn Source>, Processor)>,
    /// The sinks the pipeline waits for, by the name logs call them.
    outputs: Vec<(String, Box<dyn Output>)>,
    /// The optional sinks and the notifiers.
    extras: Vec<Extra>,
    /// Keeps what has to survive a restart, if a check needs that.
    state: Option<FileStateStore>,
    /// The files the parts write, each with the part that writes it.
    writes: Vec<(String, PathBuf)>,
    /// The series the pipeline has on `/metrics`.
    shape: Shape,
}

/// Refuses pipelines that cannot be shown to fit in the memory budget, and says how many lanes
/// each may read within it; `None` without a budget.
///
/// # Arguments
///
/// * `budget_mib` - the memory budget, if one is set.
/// * `pipelines` - the pipelines that are about to run.
/// * `metered` - whether metrics are served, which the estimate then counts.
fn within_budget(
    budget_mib: Option<NonZeroU64>,
    pipelines: &[Parts],
    metered: bool,
) -> Result<Option<usize>, Error> {
    let Some(budget_mib) = budget_mib else {
        return Ok(None);
    };
    let mut planned = Vec::new();
    for parts in pipelines {
        // The workers are all alike.
        let Some((_, processor)) = parts.workers.first() else {
            continue;
        };
        let footprint = processor
            .footprint(MAX_BATCH as u64)
            .map_err(|e| within(&format!("Pipeline '{}'", parts.name), e))?;
        planned.push(budget::Pipeline {
            name: &parts.name,
            sources: parts.workers.iter().map(|(s, _)| s.as_ref()).collect(),
            outputs: &parts.outputs,
            extras: &parts.extras,
            footprint,
            metrics: metered.then_some(&parts.shape),
        });
    }
    budget::check(budget_mib, &planned).map(Some)
}

/// Pairs each file a part writes with the name of the part.
///
/// # Arguments
///
/// * `place` - the part, such as `source`.
/// * `paths` - the files it writes.
fn named(place: &str, paths: Vec<PathBuf>) -> Vec<(String, PathBuf)> {
    paths
        .into_iter()
        .map(|path| (place.to_string(), path))
        .collect()
}

/// Which part writes each file, over all the pipelines of a file.
#[derive(Debug, Default)]
struct Written(HashMap<PathBuf, String>);

impl Written {
    /// Takes the files of one pipeline, refusing one that is written already: what one writer
    /// stores, the other would cut or overwrite.
    ///
    /// # Arguments
    ///
    /// * `pipeline` - name of the pipeline.
    /// * `writes` - its files, each with the part that writes it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a file is written twice, however it is spelled.
    fn claim(&mut self, pipeline: &str, writes: &[(String, PathBuf)]) -> Result<(), Error> {
        for (place, path) in writes {
            let by = format!("{place} of pipeline '{pipeline}'");
            if let Some(other) = self.0.insert(bootstrap::resolved(path), by) {
                // Without the path, which may be what a variable held.
                return Err(Error::Config(format!(
                    "Pipeline '{pipeline}': {place} writes a file that {other} writes already"
                )));
            }
        }
        Ok(())
    }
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
        self.start_observed(file, cancel, &Health::default())
    }

    /// Like [`Engine::start`], and records in `health` what each pipeline is doing.
    ///
    /// # Arguments
    ///
    /// * `file` - the pipelines to build.
    /// * `cancel` - cancel it to stop every pipeline that was started.
    /// * `health` - gets every pipeline of the file, the skipped ones as stopped.
    ///
    /// # Errors
    ///
    /// As [`Engine::start`].
    pub fn start_observed(
        &self,
        file: &PipelinesFile,
        cancel: &CancellationToken,
        health: &Health,
    ) -> Result<Vec<Running>, Error> {
        self.start_within(file, cancel, health, None, None)
    }

    /// Starts the pipelines, if their settings fit in the memory budget.
    ///
    /// # Arguments
    ///
    /// * `file` - the pipeline definitions.
    /// * `cancel` - cancel it to stop the pipelines.
    /// * `health` - where each pipeline reports how it is doing.
    /// * `budget_mib` - the memory budget, if one is set.
    /// * `metrics` - where each pipeline counts its results; `None` if metrics are not served.
    ///   A pipeline that ran before goes on with the counters it had.
    fn start_within(
        &self,
        file: &PipelinesFile,
        cancel: &CancellationToken,
        health: &Health,
        budget_mib: Option<NonZeroU64>,
        metrics: Option<&Metrics>,
    ) -> Result<Vec<Running>, Error> {
        let mut pipelines = Vec::new();
        let mut written = Written::default();
        for config in &file.pipelines {
            match self.assemble(config, &file.connections) {
                Ok(parts) => {
                    written.claim(&config.name, &parts.writes)?;
                    pipelines.push(parts);
                }
                Err(Error::Config(e)) => {
                    return Err(Error::Config(format!("Pipeline '{}': {e}", config.name)));
                }
                Err(e) => {
                    error!(pipeline = %config.name, error = %e,
                           "Failed to create the pipeline — skipped");
                    // Dropped at once, which records it as stopped.
                    drop(health.reporter(&config.name));
                }
            }
        }

        let fits = within_budget(budget_mib, &pipelines, metrics.is_some())?;

        Ok(pipelines
            .into_iter()
            .filter_map(|parts| {
                let name = parts.name.clone();
                info!(pipeline = %name, "Spawning pipeline");
                let mut workers = parts.workers.into_iter();
                let (source, processor) = workers.next()?;
                // Once for the pipeline, whatever the number of its workers.
                let metered = metrics.map(|metrics| metrics.meter(parts.shape));
                let mut runner = PipelineRunner::new(
                    parts.name,
                    source,
                    parts.outputs,
                    processor,
                    cancel.child_token(),
                )
                .also_feeding(parts.extras)
                .reporting(health.reporter(&name))
                .within_budget(fits)
                .measured(metered);
                for (source, processor) in workers {
                    runner = runner.with_worker(source, processor);
                }
                if let Some(state) = parts.state {
                    runner = runner.keeping(Box::new(state));
                }
                Some((name, tokio::spawn(async move { runner.run().await })))
            })
            .collect())
    }

    /// Makes the source of each worker.
    ///
    /// # Arguments
    ///
    /// * `config` - the pipeline.
    /// * `connections` - the named connections of the file.
    fn sources(
        &self,
        config: &PipelineConfig,
        connections: &Mapping,
    ) -> Result<Vec<Box<dyn Source>>, Error> {
        if config.workers.get() > MOST_WORKERS {
            return Err(Error::Config(format!(
                "workers: {} are more than the {MOST_WORKERS} a pipeline can have",
                config.workers
            )));
        }
        let source = || {
            self.component(connections, &config.source.settings, |own| {
                let mut source = self.registry.create_source(&config.source.kind, own)?;
                if config.workers.get() > 1 {
                    source.share(config.workers)?;
                }
                Ok(source)
            })
            .map_err(|e| within("source", e))
        };
        (0..config.workers.get()).map(|_| source()).collect()
    }

    /// Builds the source, output and checks of one configured pipeline, without starting it.
    ///
    /// # Arguments
    ///
    /// * `config` - one pipeline of the pipeline file.
    /// * `connections` - the connections of that file.
    fn assemble(&self, config: &PipelineConfig, connections: &Mapping) -> Result<Parts, Error> {
        let sources = self.sources(config, connections)?;
        let mut writes = Vec::new();
        for (at, source) in sources.iter().enumerate() {
            let place = match at {
                0 => "source".to_string(),
                _ => format!("source (worker {})", at + 1),
            };
            writes.extend(named(&place, source.writes()));
        }
        let reads_from = sources.first().and_then(|source| source.reads_from());
        let mut outputs = Vec::new();
        let mut extras = Vec::new();
        for (at, sink) in config.sinks.iter().enumerate() {
            let place = format!("sinks[{at}] ({})", sink.kind);
            let output = self
                .component(connections, &sink.settings, |own| {
                    self.registry.create_output(&sink.kind, own)
                })
                .map_err(|e| within(&place, e))?;
            // Without what they name, which may be what a variable held.
            if sink.kind == config.source.kind
                && let Some(target) = output.writes_to()
                && reads_from.as_ref() == Some(&target)
            {
                return Err(Error::Config(format!(
                    "{place}: writes to what the pipeline reads, so it would check its own results"
                )));
            }
            writes.extend(named(&place, output.writes()));
            // What the sink is given; by default, everything.
            let output: Box<dyn Output> = match sink.publish {
                Publish::All => output,
                publish => Box::new(Filtered::new(output, publish)),
            };
            if sink.required {
                outputs.push((place, output));
            } else {
                extras.push(Extra {
                    label: place,
                    receiver: Receiver::Output(output),
                });
            }
        }
        // Else nothing would be stored before positions are committed.
        if outputs.is_empty() {
            return Err(Error::Config(
                "sinks: at least one has to be required".to_string(),
            ));
        }
        for (at, notifier) in config.notifiers.iter().enumerate() {
            let place = format!("notifiers[{at}] ({})", notifier.kind);
            let built = self
                .component(connections, &notifier.settings, |own| {
                    self.registry.create_notifier(&notifier.kind, own)
                })
                .map_err(|e| within(&place, e))?;
            extras.push(Extra {
                label: place,
                receiver: Receiver::Notifier(built),
            });
        }

        let (targets, records) = self.targets(config)?;
        let shape = series(config, &targets, &records);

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
        let mut workers = Vec::new();
        for source in sources {
            let (targets, records) = self.targets(config)?;
            let processor =
                Processor::with_records(&config.name, source.stream(), limits, targets, records)?;
            workers.push((source, processor));
        }
        let state = state_store(config)?;
        // A `state_file` that no check needs is never written.
        if let (Some(_), Some(path)) = (&state, &config.state_file) {
            let temporary = state::temporary(path).into();
            writes.extend(named("state_file", vec![path.clone(), temporary]));
        }
        Ok(Parts {
            name: config.name.clone(),
            workers,
            outputs,
            extras,
            state,
            writes,
            shape,
        })
    }

    /// Describes the checks of one configured pipeline, for its processor to build: those of
    /// single fields, and those of several fields of a record.
    ///
    /// # Arguments
    ///
    /// * `config` - one pipeline of the pipeline file.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if an extract mode or the settings of a check are refused.
    fn targets(
        &self,
        config: &PipelineConfig,
    ) -> Result<(Vec<TargetSpec>, Vec<RecordSpec>), Error> {
        let (mut targets, mut records) = (Vec::new(), Vec::new());
        for target in &config.targets {
            match target.reads()? {
                Reads::Field(field, extract) => {
                    let whose = format!("field '{field}'");
                    targets.push(TargetSpec {
                        field: field.to_string(),
                        path: json_root(&whose, extract)?,
                        checks: specs(&whose, &target.checks, |kind, own| {
                            let registry = Arc::clone(&self.registry);
                            Box::new(move || registry.create_check(&kind, &own))
                        })?,
                    });
                }
                Reads::Record(record, fields) => {
                    let whose = format!("record '{record}'");
                    let names: Vec<String> = fields
                        .into_iter()
                        .flat_map(BTreeMap::keys)
                        .cloned()
                        .collect();
                    let fields = fields.into_iter().flatten().map(|(name, extract)| {
                        let path = json_root(&format!("{whose}, field '{name}'"), extract)?;
                        Ok((name.clone(), path))
                    });
                    records.push(RecordSpec {
                        name: record.to_string(),
                        fields: fields.collect::<Result<_, Error>>()?,
                        checks: specs(&whose, &target.checks, |kind, own| {
                            let registry = Arc::clone(&self.registry);
                            let names = names.clone();
                            Box::new(move || {
                                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                                registry.create_record_check(&kind, &own, &names)
                            })
                        })?,
                    });
                }
            }
        }
        Ok((targets, records))
    }

    /// Builds a source, sink or notifier from its settings and those of its connection, with `${NAME}`
    /// replaced.
    ///
    /// Where an error quotes a value of a variable as it was given, plainly or as `{:?}` writes
    /// it, it shows `${NAME}` instead. A value that a provider shortens, splits or otherwise
    /// changes before quoting it is not recognized, so providers must not quote secrets at all.
    ///
    /// # Arguments
    ///
    /// * `connections` - the connections of the pipeline file.
    /// * `written` - the settings as the pipeline file has them.
    /// * `create` - builds the component from the finished settings.
    fn component<T>(
        &self,
        connections: &Mapping,
        written: &Mapping,
        create: impl FnOnce(&Settings) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut value = json(&connections::resolve(connections, written)?)?;
        let inserted = self.variables.expand(&mut value)?;
        create(&Settings::new(value)).map_err(|e| inserted.hide(e))
    }

    /// Reads the configuration, then checks it or runs the pipelines.
    ///
    /// # Arguments
    ///
    /// * `arguments` - what the command line asks for.
    async fn obey(&self, arguments: &Arguments) -> Result<(), Error> {
        if let Command::Profile(options) = &arguments.command {
            println!("{}", self.profile(options).await?);
            return Ok(());
        }
        let config = bootstrap::load_config(arguments.config.as_deref().map(Path::new))?;
        info!(?config, "Global configuration ready");
        let file = bootstrap::load_pipelines(&config.pipelines_path)?;

        if arguments.command == Command::Check {
            self.check_within(
                &file,
                config.memory_budget_mib,
                config.metrics_address.is_some(),
            )?;
            println!(
                "configuration is valid: {} pipeline(s)",
                file.pipelines.len()
            );
            return Ok(());
        }
        self.run_until_signal(&config, &file).await
    }

    /// Samples a stream and writes a proposed pipeline for it.
    ///
    /// # Arguments
    ///
    /// * `options` - what the command line asks for.
    async fn profile(&self, options: &profile::Options) -> Result<String, Error> {
        let config = bootstrap::load_source(&options.source)?;
        let mut source = self
            .component(&Mapping::new(), &config.settings, |own| {
                self.registry.create_source(&config.kind, own)
            })
            .map_err(|e| within("source", e))?;
        let kinds = self.registry.kinds();
        profile::run(
            options,
            &config,
            source.as_mut(),
            |what, kind| kinds.contains(&(what, kind)),
            |text| self.check(&bootstrap::parse_pipelines(text)?),
        )
        .await
    }

    /// Builds every pipeline without starting any, so nothing is read and no group is joined.
    ///
    /// # Arguments
    ///
    /// * `file` - the pipelines to build.
    ///
    /// # Errors
    ///
    /// Returns the first pipeline that cannot be built.
    pub fn check(&self, file: &PipelinesFile) -> Result<(), Error> {
        self.check_within(file, None, false)
    }

    /// [`Engine::check`], with the memory budget.
    ///
    /// # Arguments
    ///
    /// * `file` - the pipeline definitions.
    /// * `budget_mib` - the memory budget, if one is set.
    /// * `metered` - whether metrics are served, which the estimate then counts.
    fn check_within(
        &self,
        file: &PipelinesFile,
        budget_mib: Option<NonZeroU64>,
        metered: bool,
    ) -> Result<(), Error> {
        let mut written = Written::default();
        let mut pipelines = Vec::new();
        for config in &file.pipelines {
            let parts = self
                .assemble(config, &file.connections)
                .map_err(|e| within(&format!("Pipeline '{}'", config.name), e))?;
            written.claim(&config.name, &parts.writes)?;
            pipelines.push(parts);
        }
        within_budget(budget_mib, &pipelines, metered).map(|_| ())
    }

    /// Runs the pipelines until Ctrl+C or `SIGTERM`.
    ///
    /// # Arguments
    ///
    /// * `config` - the settings of the process.
    /// * `file` - the pipelines to run.
    async fn run_until_signal(
        &self,
        config: &AppConfig,
        file: &PipelinesFile,
    ) -> Result<(), Error> {
        info!("dqstream engine starting...");

        let health = Health::default();
        if let Some(address) = config.health_address {
            let listener = TcpListener::bind(address)
                .await
                .map_err(|e| Error::Config(format!("health_address {address}: {e}")))?;
            // With port 0 the system picks one.
            let bound = listener.local_addr().unwrap_or(address);
            info!(address = %bound, "Answering health probes");
            tokio::spawn(health.clone().serve(listener));
        }

        let metrics = match config.metrics_address {
            Some(address) => {
                let listener = TcpListener::bind(address)
                    .await
                    .map_err(|e| Error::Config(format!("metrics_address {address}: {e}")))?;
                // With port 0 the system picks one.
                let bound = listener.local_addr().unwrap_or(address);
                info!(address = %bound, "Serving metrics");
                let metrics = Metrics::new(health.clone());
                tokio::spawn(metrics.clone().serve(listener));
                Some(metrics)
            }
            None => None,
        };

        // Cancelling this token stops every pipeline.
        let cancel = CancellationToken::new();
        let running = self.start_within(
            file,
            &cancel,
            &health,
            config.memory_budget_mib,
            metrics.as_ref(),
        )?;

        info!(pipelines = running.len(), "Pipelines started");

        // The files are not compared with those of the other pipelines again, and there is no
        // warning about more lanes than the budget holds: both were done at the first start.
        let restart = |name: &str| {
            let config = file.pipelines.iter().find(|config| config.name == name)?;
            let alone = PipelinesFile {
                pipelines: vec![config.clone()],
                ..file.clone()
            };
            // With the same series, so that its counters go on.
            self.start_within(&alone, &cancel, &health, None, metrics.as_ref())
                .inspect_err(|e| error!(pipeline = %name, error = %e, "Cannot start again"))
                .ok()?
                .pop()
        };
        supervise(running, &cancel, shutdown_signal(), restart).await?;

        info!("dqstream engine shut down.");
        Ok(())
    }
}

/// Waits for `shutdown`, then stops the pipelines.
///
/// A pipeline that stops by itself does not stop the others and is started again after a wait, see
/// [`RESTART`]. Once none is running there is nothing to wait for, and the process has to fail so
/// that its supervisor notices and starts them all again.
///
/// # Arguments
///
/// * `running` - the started pipelines.
/// * `cancel` - cancelled when `shutdown` resolves, to stop the pipelines.
/// * `shutdown` - resolves when the process is told to stop.
/// * `restart` - starts the pipeline of that name again, or logs why it cannot.
async fn supervise(
    running: Vec<Running>,
    cancel: &CancellationToken,
    shutdown: impl Future<Output = std::io::Result<()>>,
    restart: impl Fn(&str) -> Option<Running>,
) -> Result<(), Error> {
    let mut pipelines = JoinSet::new();
    let watch = |pipelines: &mut JoinSet<Ended>, (name, handle): Running| {
        pipelines.spawn(async move { (name, handle.await) });
    };
    for started in running {
        watch(&mut pipelines, started);
    }
    // The stopped pipelines, each sleeping until it is its turn.
    let mut waiting = JoinSet::new();
    // The wait of each pipeline that stopped before, and when that wait was over.
    let mut waits: HashMap<String, (Duration, Instant)> = HashMap::new();
    let mut wait_for = |waiting: &mut JoinSet<String>, name: String| {
        let wait = match waits.get(&name) {
            Some((wait, since)) if since.elapsed() < RESTART.1 => (*wait * 2).min(RESTART.1),
            _ => RESTART.0,
        };
        waits.insert(name.clone(), (wait, Instant::now() + wait));
        info!(pipeline = %name, seconds = wait.as_secs(), "Starting the pipeline again after a wait");
        waiting.spawn(async move {
            tokio::time::sleep(wait).await;
            name
        });
    };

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
            Some(ended) = pipelines.join_next() => {
                let stopped = ended.as_ref().ok().map(|(name, _)| name.clone());
                report(ended);
                if let Some(name) = stopped && !pipelines.is_empty() {
                    wait_for(&mut waiting, name);
                }
            }
            Some(Ok(name)) = waiting.join_next() => match restart(&name) {
                Some(started) => watch(&mut pipelines, started),
                None => wait_for(&mut waiting, name),
            },
        }
    }
    Err(Error::Permanent("no pipeline is left running".into()))
}

/// The series a pipeline has on `/metrics`.
///
/// # Arguments
///
/// * `config` - the pipeline, for its name and for its sinks and notifiers: `/metrics` calls
///   each by its place in the file.
/// * `targets` - its fields with their checks.
/// * `records` - its records with their checks.
fn series(config: &PipelineConfig, targets: &[TargetSpec], records: &[RecordSpec]) -> Shape {
    // In the order the processor gives the results of a window: the checks of fields, then
    // those of records, whatever the order of the pipeline file.
    let mut shape = Shape::new(&config.name);
    for target in targets {
        for check in &target.checks {
            shape.check(&target.field, &check.name);
        }
    }
    for record in records {
        for check in &record.checks {
            shape.check(&record.name, &check.name);
        }
    }
    // The sinks the pipeline waits for, in the order it tries them, then its other sinks and its
    // notifiers, in the order they are started.
    let sinks = || config.sinks.iter().enumerate();
    for (at, sink) in sinks().filter(|(_, sink)| sink.required) {
        shape.sink(&format!("sinks[{at}]"), sink.publish, true);
    }
    for (at, sink) in sinks().filter(|(_, sink)| !sink.required) {
        shape.sink(&format!("sinks[{at}]"), sink.publish, false);
    }
    for at in 0..config.notifiers.len() {
        // A notifier is offered only what alerts, and asked for all of that.
        shape.sink(&format!("notifiers[{at}]"), Publish::All, false);
    }
    shape
}

/// Where a pipeline keeps its state: nowhere, unless a check needs to remember something.
///
/// # Arguments
///
/// * `config` - one pipeline of the pipeline file.
///
/// # Errors
///
/// Returns [`Error::Config`] if a check alerts after several windows and there is no usable
/// place to remember them.
fn state_store(config: &PipelineConfig) -> Result<Option<FileStateStore>, Error> {
    let counting = config.targets.iter().find_map(|target| {
        let check = target.checks.iter().find(|c| c.alert_after.is_some())?;
        Some((target.place(), check.name.as_ref().unwrap_or(&check.kind)))
    });
    match (counting, &config.state_file) {
        (None, _) => Ok(None),
        (Some(_), Some(path)) => FileStateStore::new(path).map(Some),
        (Some((place, check)), None) => Err(Error::Config(format!(
            "{place}, check '{check}': alert_after needs the pipeline to set state_file"
        ))),
    }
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

/// The rule that finds a field.
///
/// # Arguments
///
/// * `place` - the field, for the message.
/// * `extract` - how the pipeline file says to find it.
fn json_root(place: &str, extract: &ExtractConfig) -> Result<String, Error> {
    match extract.mode {
        ExtractMode::JsonRoot => Ok(extract.rule.clone()),
        ExtractMode::Regex => Err(Error::Config(format!(
            "{place}: only the json_root extract mode is supported"
        ))),
    }
}

/// Describes the checks of one field or record.
///
/// # Arguments
///
/// * `whose` - the field or record, for messages.
/// * `entries` - its checks in the pipeline file.
/// * `builder` - says how a check is built from its kind and settings.
fn specs<C: ?Sized + 'static>(
    whose: &str,
    entries: &[CheckEntry],
    builder: impl Fn(String, Settings) -> CheckBuilder<C>,
) -> Result<Vec<Configured<C>>, Error> {
    entries
        .iter()
        .map(|entry| {
            let name = entry.name.clone().unwrap_or_else(|| entry.kind.clone());
            let place = format!("{whose}, check '{name}'");
            let build = builder(entry.kind.clone(), settings(&entry.config)?);
            Ok(Configured {
                name,
                kind: entry.kind.clone(),
                violations: entry.violations,
                alert_after: entry.alert_after,
                build: Box::new(move || build().map_err(|e| within(&place, e))),
            })
        })
        .collect()
}

/// Hands settings to a provider in a form that does not depend on the file format.
///
/// # Arguments
///
/// * `value` - the settings as read from the pipeline file.
fn settings(value: &impl serde::Serialize) -> Result<Settings, Error> {
    json(value).map(Settings::new)
}

/// The settings as JSON.
///
/// # Arguments
///
/// * `value` - the settings as read from the pipeline file.
fn json(value: &impl serde::Serialize) -> Result<serde_json::Value, Error> {
    serde_json::to_value(value).map_err(|e| Error::Config(format!("settings: {e}")))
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
    use tokio::{sync::oneshot, time::Instant};
    use tokio_util::sync::CancellationToken;

    use super::{RESTART, Running, supervise};

    fn failing(name: &str) -> Running {
        let task = tokio::spawn(async { Err(Error::Permanent("broken".into())) });
        (name.into(), task)
    }

    #[tokio::test]
    async fn fails_when_no_pipeline_is_left() {
        for running in [Vec::new(), vec![failing("a"), failing("b")]] {
            let outcome = supervise(running, &CancellationToken::new(), pending(), |_| None).await;
            assert!(matches!(outcome, Err(Error::Permanent(_))), "{outcome:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn starts_a_stopped_pipeline_again_after_growing_waits() {
        let healthy = ("healthy".into(), tokio::spawn(pending()));
        let begun = Instant::now();
        let tries = std::cell::RefCell::new(Vec::new());
        let (signal, received) = oneshot::channel::<()>();
        let signal = std::cell::Cell::new(Some(signal));

        let outcome = supervise(
            vec![failing("broken"), healthy],
            &CancellationToken::new(),
            async {
                received.await.map_err(std::io::Error::other)?;
                // Ends the test without waiting for the healthy pipeline.
                Err(std::io::Error::other("enough"))
            },
            |name| {
                assert_eq!(name, "broken");
                let mut tries = tries.borrow_mut();
                tries.push(begun.elapsed().as_secs());
                match tries.len() {
                    // It cannot even be built.
                    2 => None,
                    // It works for long, so the wait starts over.
                    7 => Some((
                        name.into(),
                        tokio::spawn(async {
                            tokio::time::sleep(RESTART.1).await;
                            Err(Error::Permanent("broken later".into()))
                        }),
                    )),
                    8 => {
                        let _ = signal.take().expect("once").send(());
                        Some(failing(name))
                    }
                    _ => Some(failing(name)),
                }
            },
        )
        .await;

        assert!(outcome.is_err(), "{outcome:?}");
        // Waits of 10, 20, 40, 80, 160, 300 and 300 seconds, then 300 of work and 10 of waiting.
        assert_eq!(tries.into_inner(), [10, 30, 70, 150, 310, 610, 910, 1220]);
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
        let outcome = supervise(
            running,
            &cancel,
            async { received.await.map_err(std::io::Error::other) },
            |_| None,
        )
        .await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(cancel.is_cancelled());
    }
}
