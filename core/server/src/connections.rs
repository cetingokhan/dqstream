// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Connections declared once in the pipeline file and referred to by sources and sinks.
//!
//! A connection is a named set of settings. The engine does not know what they mean: it adds
//! them to those of the source, sink or notifier that names it, and the provider validates the whole.

use dqstream_sdk::Error;
use oneyaml::{Mapping, Value};

use crate::config::{PipelineConfig, PipelinesFile};

/// The setting of a source, sink or notifier that names a connection.
const REFERENCE: &str = "connection_ref";

/// The settings of a source, sink or notifier, with those of the connection it refers to, if any.
///
/// # Arguments
///
/// * `connections` - the `connections` of the pipeline file.
/// * `written` - the settings of the source, sink or notifier as the file has them.
///
/// # Errors
///
/// Returns [`Error::Config`] if there is no such connection, it holds `kind` or
/// `connection_ref`, or a setting is made both in it and next to the reference. Messages hold
/// names, never values.
pub(crate) fn resolve(connections: &Mapping, written: &Mapping) -> Result<Mapping, Error> {
    let mut settings = written.clone();
    let Some(reference) = settings.remove(&Value::from(REFERENCE)) else {
        return Ok(settings);
    };
    let name = reference.as_str().ok_or_else(|| {
        Error::Config(format!("`{REFERENCE}` has to be the name of a connection"))
    })?;
    let shared = connections
        .get_str(name)
        .ok_or_else(|| {
            Error::Config(format!(
                "there is no connection '{name}' under `connections`"
            ))
        })?
        // A tag changes nothing about what the connection holds.
        .untag_ref()
        .as_mapping()
        .ok_or_else(|| Error::Config(format!("connection '{name}' has to be a map of settings")))?;
    if let Some(key) = ["kind", "required", "publish", REFERENCE]
        .into_iter()
        .find(|key| shared.get_str(key).is_some())
    {
        return Err(Error::Config(format!(
            "connection '{name}' cannot hold `{key}`, which belongs to a source, sink or notifier"
        )));
    }
    for (key, value) in shared {
        if settings.insert(key.clone(), value.clone()).is_some() {
            return Err(Error::Config(format!(
                "`{}` is set both here and in connection '{name}'",
                key.as_str().unwrap_or("?")
            )));
        }
    }
    Ok(settings)
}

/// The settings of the source, the sinks and the notifiers of a pipeline, each with the name an
/// error calls it by.
///
/// # Arguments
///
/// * `pipeline` - one pipeline of the file.
fn parts(pipeline: &PipelineConfig) -> impl Iterator<Item = (String, &Mapping)> {
    let sinks = pipeline
        .sinks
        .iter()
        .enumerate()
        .map(|(at, sink)| (format!("sinks[{at}]"), &sink.settings));
    let notifiers = pipeline
        .notifiers
        .iter()
        .enumerate()
        .map(|(at, notifier)| (format!("notifiers[{at}]"), &notifier.settings));
    std::iter::once(("source".to_string(), &pipeline.source.settings))
        .chain(sinks)
        .chain(notifiers)
}

/// Looks at every reference of a file before anything is built: first that each one can be
/// followed, then that no connection is left over. Nothing would look at the settings of an unused
/// one, so a mistake in them would go unnoticed.
///
/// # Arguments
///
/// * `file` - the whole pipeline file.
///
/// # Errors
///
/// Returns [`Error::Config`] for the first source, sink or notifier whose reference [`resolve`] refuses,
/// naming its pipeline, and otherwise for the first unused connection. A mistyped name is so
/// reported as such, not as the connection it leaves unused.
pub(crate) fn check(file: &PipelinesFile) -> Result<(), Error> {
    for pipeline in &file.pipelines {
        for (part, settings) in parts(pipeline) {
            resolve(&file.connections, settings).map_err(|e| {
                Error::Config(match e {
                    Error::Config(why) => format!("Pipeline '{}': {part}: {why}", pipeline.name),
                    other => other.to_string(),
                })
            })?;
        }
    }
    let used: Vec<&str> = file
        .pipelines
        .iter()
        .flat_map(parts)
        .filter_map(|(_, settings)| settings.get_str(REFERENCE)?.as_str())
        .collect();
    let unused = file
        .connections
        .keys()
        .map(|name| name.as_str().unwrap_or("?"))
        .find(|name| !used.contains(name));
    match unused {
        Some(name) => Err(Error::Config(format!(
            "connection '{name}' is not used by any source, sink or notifier"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use oneyaml::Mapping;

    use super::resolve;

    fn mapping(yaml: &str) -> Mapping {
        oneyaml::from_str(yaml).expect("a mapping")
    }

    #[test]
    fn adds_the_settings_of_the_connection() {
        let connections = mapping("main: { url: u, security: { user: x } }");
        let written = mapping("{ connection_ref: main, topic: t }");

        let settings = resolve(&connections, &written).expect("resolved");

        assert_eq!(
            settings,
            mapping("{ topic: t, url: u, security: { user: x } }")
        );
    }

    #[test]
    fn leaves_settings_without_a_reference_as_they_are() {
        let written = mapping("{ connection: c, topic: t }");

        let settings = resolve(&Mapping::new(), &written).expect("nothing to add");

        assert_eq!(settings, written);
    }

    #[test]
    fn refuses_what_it_cannot_put_together() {
        let connections = mapping(
            "{ main: { url: u }, text: hello, typed: { kind: k }, optional: { required: false }, \
             chained: { connection_ref: main } }",
        );
        for (written, expected) in [
            (
                "{ connection_ref: other }",
                "there is no connection 'other'",
            ),
            (
                "{ connection_ref: 7 }",
                "has to be the name of a connection",
            ),
            ("{ connection_ref: text }", "'text' has to be a map"),
            ("{ connection_ref: typed }", "'typed' cannot hold `kind`"),
            (
                "{ connection_ref: optional }",
                "'optional' cannot hold `required`",
            ),
            (
                "{ connection_ref: chained }",
                "'chained' cannot hold `connection_ref`",
            ),
            (
                "{ connection_ref: main, url: v }",
                "`url` is set both here and in connection 'main'",
            ),
        ] {
            let error = resolve(&connections, &mapping(written))
                .expect_err(written)
                .to_string();
            assert!(error.contains(expected), "{error}");
        }
    }
}
