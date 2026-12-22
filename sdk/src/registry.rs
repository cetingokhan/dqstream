// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! How providers offer their components, and how the configuration asks for them.

use std::{collections::BTreeMap, fmt};

use serde::de::DeserializeOwned;

use crate::{Check, Error, Notifier, Output, RecordCheck, Source};

/// The settings of one configured component, as written by the user.
#[derive(Clone, Default)]
pub struct Settings(serde_json::Value);

/// Settings hold the values of variables, so they are not printed.
impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Settings(..)")
    }
}

impl Settings {
    /// Wraps the settings as read from the configuration.
    ///
    /// # Arguments
    ///
    /// * `value` - usually an object with one key per setting.
    #[must_use]
    pub fn new(value: serde_json::Value) -> Self {
        Self(value)
    }

    /// Reads the settings into the provider's own type.
    ///
    /// Give that type `#[serde(deny_unknown_fields)]`, so that a mistyped key is not ignored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the key that is missing, unknown or has a wrong type.
    pub fn parse<T: DeserializeOwned>(&self) -> Result<T, Error> {
        T::deserialize(&self.0).map_err(|e| Error::Config(e.to_string()))
    }
}

/// Builds a component from its settings.
pub type Factory<T> = Box<dyn Fn(&Settings) -> Result<Box<T>, Error> + Send + Sync>;

/// Builds a record check from its settings and the names of the fields it is given, in the order
/// in which it is given their values.
pub type RecordCheckFactory =
    Box<dyn Fn(&Settings, &[&str]) -> Result<Box<dyn RecordCheck>, Error> + Send + Sync>;

/// What a record check is called in messages and in [`Registry::kinds`].
const RECORD_CHECK: &str = "record check";

/// A crate that adds sources, checks, outputs or notifiers.
pub trait Provider {
    /// Name shown in logs and errors.
    fn name(&self) -> &'static str;

    /// Adds what the provider offers.
    ///
    /// # Arguments
    ///
    /// * `registry` - add every kind the provider offers to it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a kind is already taken.
    fn register(&self, registry: &mut Registry) -> Result<(), Error>;
}

/// The factories of one extension point, by kind.
struct Kinds<F>(BTreeMap<&'static str, F>);

impl<F> Default for Kinds<F> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<F> fmt::Debug for Kinds<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl<F> Kinds<F> {
    /// Adds a factory, unless the kind is taken; `what` names the extension point in errors.
    ///
    /// # Arguments
    ///
    /// * `what` - the extension point, for messages.
    /// * `kind` - the name to offer.
    /// * `factory` - builds a component from its settings.
    fn add(&mut self, what: &str, kind: &'static str, factory: F) -> Result<(), Error> {
        if self.0.contains_key(kind) {
            return Err(Error::Config(format!(
                "{what} '{kind}' is registered twice"
            )));
        }
        self.0.insert(kind, factory);
        Ok(())
    }

    /// The factory of `kind`, or an error naming the supported kinds if there is no such one.
    ///
    /// # Arguments
    ///
    /// * `what` - the extension point, for messages.
    /// * `kind` - the configured name.
    fn factory(&self, what: &str, kind: &str) -> Result<&F, Error> {
        self.0.get(kind).ok_or_else(|| {
            let offered: Vec<&str> = self.0.keys().copied().collect();
            Error::Config(format!(
                "unsupported {what} kind '{kind}'. Supported: [{}]",
                offered.join(", ")
            ))
        })
    }
}

/// Declares the [`Registry`] with its methods for each extension point.
macro_rules! extension_points {
    ($($field:ident: $trait:ident, $add:ident, $create:ident, $what:literal;)*) => {
        /// Everything the compiled-in providers offer, by kind.
        #[derive(Debug, Default)]
        pub struct Registry {
            $($field: Kinds<Factory<dyn $trait>>,)*
            /// The checks that look at several fields; made by hand, as they are built from the
            /// names of the fields, too.
            record_checks: Kinds<RecordCheckFactory>,
        }

        impl Registry {
            /// Everything on offer, as pairs of extension point and kind, such as
            /// `("source", "kafka")`.
            #[must_use]
            pub fn kinds(&self) -> Vec<(&'static str, &'static str)> {
                let mut kinds = Vec::new();
                $(kinds.extend(self.$field.0.keys().map(|kind| ($what, *kind)));)*
                kinds.extend(self.record_checks.0.keys().map(|kind| (RECORD_CHECK, *kind)));
                kinds
            }

            /// Offers a check of several fields of a record under the name `kind`.
            ///
            /// The names of the fields are chosen in the pipeline file, so the factory refuses
            /// settings that name one it was not given.
            ///
            /// # Arguments
            ///
            /// * `kind` - the name used in the configuration.
            /// * `factory` - builds a component from its settings and the names of the fields, in
            ///   the order in which the check is given their values.
            ///
            /// # Errors
            ///
            /// Returns [`Error::Config`] if the kind is already taken by another record check.
            pub fn add_record_check(
                &mut self,
                kind: &'static str,
                factory: impl Fn(&Settings, &[&str]) -> Result<Box<dyn RecordCheck>, Error>
                + Send
                + Sync
                + 'static,
            ) -> Result<(), Error> {
                self.record_checks.add(RECORD_CHECK, kind, Box::new(factory))
            }

            /// Builds the record check configured as `kind`.
            ///
            /// # Arguments
            ///
            /// * `kind` - the name used in the configuration.
            /// * `settings` - handed to the factory.
            /// * `fields` - the names of the fields, in the order of their values.
            ///
            /// # Errors
            ///
            /// Returns [`Error::Config`] if no provider offers the kind, or the factory's error.
            pub fn create_record_check(
                &self,
                kind: &str,
                settings: &Settings,
                fields: &[&str],
            ) -> Result<Box<dyn RecordCheck>, Error> {
                self.record_checks.factory(RECORD_CHECK, kind)?(settings, fields)
            }

            $(
                #[doc = concat!("Offers a ", $what, " under the name `kind`.")]
                ///
                /// # Arguments
                ///
                /// * `kind` - the name used in the configuration.
                /// * `factory` - builds a component from its settings.
                ///
                /// # Errors
                ///
                /// Returns [`Error::Config`] if the kind is already taken.
                pub fn $add(
                    &mut self,
                    kind: &'static str,
                    factory: impl Fn(&Settings) -> Result<Box<dyn $trait>, Error>
                    + Send
                    + Sync
                    + 'static,
                ) -> Result<(), Error> {
                    self.$field.add($what, kind, Box::new(factory))
                }

                #[doc = concat!("Builds the ", $what, " configured as `kind`.")]
                ///
                /// # Arguments
                ///
                /// * `kind` - the name used in the configuration.
                /// * `settings` - handed to the factory.
                ///
                /// # Errors
                ///
                /// Returns [`Error::Config`] if no provider offers the kind, or the factory's error.
                pub fn $create(
                    &self,
                    kind: &str,
                    settings: &Settings,
                ) -> Result<Box<dyn $trait>, Error> {
                    self.$field.factory($what, kind)?(settings)
                }
            )*
        }
    };
}

extension_points! {
    sources: Source, add_source, create_source, "source";
    checks: Check, add_check, create_check, "check";
    outputs: Output, add_output, create_output, "output";
    notifiers: Notifier, add_notifier, create_notifier, "notifier";
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::{Registry, Settings};
    use crate::{Check, Error, Observation, Outcome, RecordVerdict, Severity, Status};

    struct Nothing;
    impl Check for Nothing {
        fn observe(&mut self, _observation: Observation<'_>) -> RecordVerdict {
            RecordVerdict::Pass
        }
        fn finish(&mut self) -> Outcome {
            Outcome {
                status: Status::Passed,
                severity: Severity::Info,
                observed: None,
                threshold: None,
                message: String::new(),
                details: serde_json::Map::new(),
            }
        }
    }

    fn registry() -> Registry {
        let mut registry = Registry::default();
        registry
            .add_check("nothing", |_| Ok(Box::new(Nothing)))
            .expect("a free kind");
        registry
    }

    fn message(result: Result<Box<dyn Check>, Error>) -> String {
        result.map(|_| ()).expect_err("an error").to_string()
    }

    #[test]
    fn builds_a_registered_kind() {
        assert!(
            registry()
                .create_check("nothing", &Settings::default())
                .is_ok()
        );
    }

    #[test]
    fn names_the_supported_kinds_when_one_is_unknown() {
        let error = message(registry().create_check("magic", &Settings::default()));
        assert!(
            error.contains("'magic'") && error.contains("nothing"),
            "{error}"
        );
    }

    #[test]
    fn refuses_a_kind_registered_twice() {
        let mut registry = registry();
        let again = registry.add_check("nothing", |_| Ok(Box::new(Nothing)));
        assert!(matches!(again, Err(Error::Config(_))));
    }

    #[test]
    fn rejects_an_unknown_setting() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Own {}

        let settings = Settings::new(serde_json::json!({ "tpoic": "x" }));
        let error = settings.parse::<Own>().expect_err("an error").to_string();
        assert!(error.contains("tpoic"), "{error}");
    }

    #[test]
    fn does_not_print_what_the_settings_hold() {
        let settings = Settings::new(serde_json::json!({ "password": "hunter2" }));
        assert!(!format!("{settings:?}").contains("hunter2"));
    }

    impl crate::RecordCheck for Nothing {
        fn observe(&mut self, _: crate::RecordObservation<'_>) -> RecordVerdict {
            RecordVerdict::Pass
        }
        fn finish(&mut self) -> Outcome {
            Check::finish(self)
        }
    }

    #[test]
    fn builds_a_record_check_with_the_names_of_its_fields() {
        let mut registry = registry();
        // The names of checks and record checks do not get in each other's way.
        registry
            .add_record_check("nothing", |_, fields| match fields {
                ["a", "b"] => Ok(Box::new(Nothing)),
                other => Err(Error::Config(format!("{other:?}"))),
            })
            .expect("a free kind");
        assert!(registry.kinds().contains(&("record check", "nothing")));
        let create = |kind, fields: &[&str]| {
            registry
                .create_record_check(kind, &Settings::default(), fields)
                .map(|_| ())
        };
        assert!(create("nothing", &["a", "b"]).is_ok());
        assert!(create("nothing", &["a"]).is_err());
        let error = create("magic", &[]).expect_err("unknown").to_string();
        assert!(
            error.contains("unsupported record check kind 'magic'"),
            "{error}"
        );
    }
}
