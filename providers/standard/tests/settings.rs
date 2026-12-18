// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The checks of the provider as the pipeline file builds them: from settings.

use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{Error, Provider, Registry, Settings};
use serde_json::json;

fn registry() -> Registry {
    let mut registry = Registry::default();
    StandardProvider
        .register(&mut registry)
        .expect("the kinds are free");
    registry
}

#[test]
fn builds_the_checks_from_the_settings_of_the_documentation() {
    let registry = registry();
    for (kind, settings) in [
        (
            "text_pattern",
            json!({ "pattern": "[A-Z]{2}-[0-9]{4}", "min_length": 7, "max_length": 7,
                    "max_invalid_ratio": 0.01 }),
        ),
        (
            "numeric_statistics",
            json!({ "minimum_lower": 0, "maximum_upper": 1000, "mean_lower": 10,
                    "sum_upper": 50000, "standard_deviation_upper": 50 }),
        ),
    ] {
        let built = registry.create_check(kind, &Settings::new(settings));
        assert!(built.is_ok(), "{kind}: {:?}", built.err());
    }
}

#[test]
fn refuses_a_setting_that_a_check_does_not_have_and_names_it() {
    let registry = registry();
    for (kind, settings) in [
        (
            "text_pattern",
            json!({ "pattern": "a", "max_invalid_ratio": 0.1, "max_lenght": 3 }),
        ),
        (
            "numeric_statistics",
            json!({ "mean_lower": 1, "mean_uper": 3 }),
        ),
    ] {
        let Err(Error::Config(message)) = registry.create_check(kind, &Settings::new(settings))
        else {
            panic!("{kind} accepted a mistyped key");
        };
        assert!(message.contains("unknown field"), "{kind}: {message}");
    }
}
