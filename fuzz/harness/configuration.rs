// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! What has to hold for anything given as a pipeline file. The `configuration` fuzz target runs
//! it, and so do the tests of the `dqstream` binary, so that it stays correct.
//!
//! The file is read as the engine reads it, and every pipeline is built as `dqstream check` does.
//! This must not panic, a refusal must be a configuration error, and an accepted file must check
//! something. Sources and sinks open nothing: a fuzzer must not make DQStream open or create the
//! files and connections it names. The settings of the built-in checks, of the `file` source
//! and sink and of the `http` sink and notifier are read as usual; those of `kafka` are not, so
//! that `librdkafka` is not needed.
//! `psi_drift` has its settings checked but does not read its baseline, and stands in as a
//! `null_ratio`.

use std::{fs, process, thread};

use dqstream_provider_standard::{
    DuplicateRatio, FileOutputConfig, FileSourceConfig, HttpConfig, NullRatio, NullRatioSettings,
    NumericStatistics, PsiDriftSettings, Rule, SchemaDrift, TextPattern, UnreadableRatio,
    ValueType,
};
use dqstream_sdk::{
    BoxFuture, CheckResult, Error, Notifier, Output, Provider, RecordHandler, Registry, Source,
};
use dqstream_server::{Engine, bootstrap::load_pipelines, config::PipelinesFile};

/// Offers the kinds of the official providers, with sources and sinks that do nothing.
struct Offline;

/// A source and a sink that neither read nor write.
struct Nowhere;

impl Source for Nowhere {
    fn stream(&self) -> &'static str {
        "nowhere"
    }

    fn poll<'a>(
        &'a mut self,
        _: usize,
        _: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async { Ok(0) })
    }

    fn commit<'a>(&'a mut self, _: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

impl Output for Nowhere {
    fn publish<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

impl Notifier for Nowhere {
    fn notify<'a>(&'a mut self, _: &'a [CheckResult]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

impl Provider for Offline {
    fn name(&self) -> &'static str {
        "offline"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_source("file", |settings| {
            settings.parse::<FileSourceConfig>()?;
            Ok(Box::new(Nowhere))
        })?;
        registry.add_output("file", |settings| {
            settings.parse::<FileOutputConfig>()?;
            Ok(Box::new(Nowhere))
        })?;
        registry.add_source("kafka", |_| Ok(Box::new(Nowhere)))?;
        registry.add_output("kafka", |_| Ok(Box::new(Nowhere)))?;
        registry.add_output("http", |settings| {
            settings.parse::<HttpConfig>()?;
            Ok(Box::new(Nowhere))
        })?;
        registry.add_notifier("http", |settings| {
            settings.parse::<HttpConfig>()?;
            Ok(Box::new(Nowhere))
        })?;
        registry.add_notifier("hook", |_| Ok(Box::new(Nowhere)))?;
        registry.add_check("null_ratio", |settings| {
            Ok(Box::new(NullRatio::new(&settings.parse()?)?))
        })?;
        registry.add_check("duplicate_ratio", |settings| {
            Ok(Box::new(DuplicateRatio::new(&settings.parse()?)?))
        })?;
        registry.add_check("text_pattern", |settings| {
            Ok(Box::new(TextPattern::new(&settings.parse()?)?))
        })?;
        registry.add_check("value_type", |settings| {
            Ok(Box::new(ValueType::new(&settings.parse()?)?))
        })?;
        registry.add_check("numeric_statistics", |settings| {
            Ok(Box::new(NumericStatistics::new(&settings.parse()?)?))
        })?;
        registry.add_check("psi_drift", |settings| {
            settings.parse::<PsiDriftSettings>()?.validate()?;
            let stand_in = NullRatioSettings {
                max_null_ratio: 1.0,
            };
            Ok(Box::new(NullRatio::new(&stand_in)?))
        })?;
        registry.add_record_check("rule", |settings, fields| {
            Ok(Box::new(Rule::new(&settings.parse()?, fields)?))
        })?;
        registry.add_record_check("schema_drift", |settings, _| {
            Ok(Box::new(SchemaDrift::new(&settings.parse()?)?))
        })?;
        registry.add_record_check("unreadable_ratio", |settings, _| {
            Ok(Box::new(UnreadableRatio::new(&settings.parse()?)?))
        })
    }
}

/// Reads and checks one pipeline file, and says whether it was accepted.
///
/// # Arguments
///
/// * `content` - the bytes of the file.
///
/// # Panics
///
/// Panics if the engine does not do what is described above, or if no file can be written in the
/// temporary directory.
pub(crate) fn run(content: &[u8]) -> bool {
    // The engine reads a file, so there is one for each thread that runs this.
    let path = std::env::temp_dir().join(format!(
        "dqstream-fuzz-{}-{:?}.yaml",
        process::id(),
        thread::current().id()
    ));
    fs::write(&path, content).expect("a temporary file");
    let loaded = load_pipelines(
        path.to_str()
            .expect("a temporary directory with a UTF-8 name"),
    );
    fs::remove_file(&path).expect("the temporary file");

    let engine = Engine::builder()
        .provider(&Offline)
        // Not the environment, so that every machine sees the same.
        .variables(|name| (name != "UNSET").then(|| "set".to_string()))
        .build()
        .expect("kinds that are registered once");
    match loaded.and_then(|file| engine.check(&file).map(|()| file)) {
        Ok(file) => {
            checks_something(&file);
            true
        }
        Err(error) => {
            assert!(matches!(error, Error::Config(_)), "{error:?}");
            false
        }
    }
}

/// Holds an accepted file to the promise that no pipeline silently checks nothing.
///
/// # Arguments
///
/// * `file` - a file the engine accepted.
fn checks_something(file: &PipelinesFile) {
    assert!(!file.pipelines.is_empty());
    for (index, pipeline) in file.pipelines.iter().enumerate() {
        assert!(
            file.pipelines[..index]
                .iter()
                .all(|earlier| earlier.name != pipeline.name)
        );
        let processing = &pipeline.processing;
        assert!(processing.window_size.is_some_and(|size| size > 0));
        assert!(!pipeline.targets.is_empty());
        assert!(pipeline.targets.iter().all(|t| !t.checks.is_empty()));
    }
}
