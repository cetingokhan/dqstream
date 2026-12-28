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
        (
            "value_type",
            json!({ "expected": ["number"], "max_violation_ratio": 0.01 }),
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
        (
            "value_type",
            json!({ "expected": ["text"], "max_violation_ratio": 0, "max_ratio": 0 }),
        ),
    ] {
        let Err(Error::Config(message)) = registry.create_check(kind, &Settings::new(settings))
        else {
            panic!("{kind} accepted a mistyped key");
        };
        assert!(message.contains("unknown field"), "{kind}: {message}");
    }
}

#[test]
fn schema_drift_takes_the_settings_of_the_documentation_and_no_others() {
    let registry = registry();
    let build =
        |settings| registry.create_record_check("schema_drift", &Settings::new(settings), &[]);
    let documented = json!({ "object": "$.payload", "required": ["id", "amount", "currency"],
                             "optional": ["note"], "max_violation_ratio": 0, "max_names": 20 });
    let mut mistyped = documented.clone();
    mistyped["max_name"] = 3.into();
    assert!(build(documented).is_ok());
    let Err(Error::Config(message)) = build(mistyped) else {
        panic!("accepted a mistyped key");
    };
    assert!(message.contains("unknown field"), "{message}");
}

#[test]
fn an_unknown_type_is_refused_with_the_types_there_are() {
    let settings = json!({ "expected": ["string"], "max_violation_ratio": 0 });
    let Err(Error::Config(message)) =
        registry().create_check("value_type", &Settings::new(settings))
    else {
        panic!("accepted an unknown type");
    };
    assert!(message.contains("composite"), "{message}");
}
