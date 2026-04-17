// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

use crate::config::{AppConfig, PipelinesFile, SUPPORTED_SOURCE_KINDS};
use dqstream_common::DqsError;
use figment::{Figment, providers::{Env, Format, Serialized, Toml}};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

pub fn init_logging() {
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
}

pub fn load_config() -> Result<AppConfig, figment::Error> {
    let default_config = AppConfig {
        pipelines_path: "pipelines.yaml".to_string(),
    };

    let config: AppConfig = Figment::new()
        .merge(Serialized::defaults(&default_config))
        .merge(Toml::file("config.toml"))
        .merge(Env::prefixed("DQSTREAM_").split("_"))
        .extract()?;

    info!("Configuration loaded successfully");
    Ok(config)
}

pub fn load_pipelines(path: &str) -> Result<PipelinesFile, DqsError> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        DqsError::Config(format!("Failed to read pipelines file '{path}': {e}"))
    })?;

    let file: PipelinesFile = serde_yaml::from_str(&content).map_err(|e| {
        DqsError::Config(format!("Failed to parse pipelines YAML: {e}"))
    })?;

    if file.pipelines.is_empty() {
        return Err(DqsError::Config(
            "pipelines.yaml must define at least one pipeline".to_string(),
        ));
    }

    // Check for duplicate pipeline names.
    let mut seen = std::collections::HashSet::new();
    for p in &file.pipelines {
        if !seen.insert(&p.name) {
            return Err(DqsError::Config(format!(
                "Duplicate pipeline name: '{}'",
                p.name
            )));
        }
    }



    for p in &file.pipelines {
        let name = &p.name;

        if !SUPPORTED_SOURCE_KINDS.contains(&p.source.kind.as_str()) {
            return Err(DqsError::Config(format!(
                "Pipeline '{name}': unsupported source kind '{}'. Supported: [{}]",
                p.source.kind,
                SUPPORTED_SOURCE_KINDS.join(", ")
            )));
        }

        if p.processing.window_size == 0 {
            return Err(DqsError::Config(format!(
                "Pipeline '{name}': window_size must be greater than 0"
            )));
        }
    }

    info!(
        count = file.pipelines.len(),
        "Pipelines loaded from '{path}'"
    );
    Ok(file)
}
