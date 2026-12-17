// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Connections declared once in the pipeline file and referred to by sources and sinks.
//!
//! A connection is a named set of settings. The engine does not know what they mean: it adds
//! them to those of the source or sink that names it, and the provider validates the whole.

use dqstream_sdk::Error;
use serde_yaml::Mapping;

use crate::config::PipelinesFile;

/// The setting of a source or sink that names a connection.
const REFERENCE: &str = "connection_ref";

/// The settings of a source or sink, with those of the connection it refers to, if any.
///
/// # Arguments
///
/// * `connections` - the `connections` of the pipeline file.
/// * `written` - the settings of the source or sink as the file has them.
///
/// # Errors
///
/// Returns [`Error::Config`] if there is no such connection, or a setting is made both in the
/// connection and next to the reference. Messages hold names, never values.
pub(crate) fn resolve(connections: &Mapping, written: &Mapping) -> Result<Mapping, Error> {
    let mut settings = written.clone();
    let Some(reference) = settings.remove(REFERENCE) else {
        return Ok(settings);
    };
    let name = reference.as_str().ok_or_else(|| {
        Error::Config(format!("`{REFERENCE}` has to be the name of a connection"))
    })?;
    let shared = connections
        .get(name)
        .ok_or_else(|| {
            Error::Config(format!(
                "there is no connection '{name}' under `connections`"
            ))
        })?
        .as_mapping()
        .ok_or_else(|| Error::Config(format!("connection '{name}' has to be a map of settings")))?;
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

/// Refuses a connection that no source or sink refers to: nothing would look at its settings, so
/// a mistake in them would go unnoticed.
///
/// # Arguments
///
/// * `file` - the whole pipeline file.
///
/// # Errors
///
/// Returns [`Error::Config`] naming the first such connection.
pub(crate) fn refuse_unused(file: &PipelinesFile) -> Result<(), Error> {
    let used: Vec<&str> = file
        .pipelines
        .iter()
        .flat_map(|pipeline| [&pipeline.source.settings, &pipeline.sink.settings])
        .filter_map(|settings| settings.get(REFERENCE)?.as_str())
        .collect();
    let unused = file
        .connections
        .keys()
        .map(|name| name.as_str().unwrap_or("?"))
        .find(|name| !used.contains(name));
    match unused {
        Some(name) => Err(Error::Config(format!(
            "connection '{name}' is not used by any source or sink"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use serde_yaml::Mapping;

    use super::resolve;

    fn mapping(yaml: &str) -> Mapping {
        serde_yaml::from_str(yaml).expect("a mapping")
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
        let connections = mapping("{ main: { url: u }, text: hello }");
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
