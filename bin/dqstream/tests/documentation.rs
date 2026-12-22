// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The documentation agrees with the code: every provider has its documentation, every kind and
//! setting it offers is described there, and the configuration examples are accepted.

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use dqstream_provider_kafka::KafkaProvider;
use dqstream_provider_standard::StandardProvider;
use dqstream_sdk::{Error, Provider, Registry, Settings};
use dqstream_server::{Engine, bootstrap::load_pipelines};
use oneyaml::{Mapping, Value};
use tokio_util::sync::CancellationToken;

/// The providers of this repository, by their folder in `providers/`.
const PROVIDERS: [(&str, &dyn Provider); 2] =
    [("kafka", &KafkaProvider), ("standard", &StandardProvider)];

/// A setting no component has, used to make it name the ones it does have.
const PROBE: &str = "__probe__";

/// The section every provider's documentation ends with.
const LIMITS: &str = "## Guarantees and limits";

/// A complete pipeline that fragments in the documentation are placed into.
const BASE: &str = r#"
name: example
source: { kind: file, path: orders.ndjson }
sinks: [{ kind: file, path: results.ndjson }]
processing: { window_size: 1000 }
targets:
  - field: amount
    extract: { mode: json_root, rule: "$.payload.amount" }
    checks:
      - { kind: null_ratio, config: { max_null_ratio: 0.05 } }
"#;

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn every_provider_crate_is_checked_here() {
    let folders: BTreeSet<String> = fs::read_dir(repository().join("providers"))
        .expect("the providers folder")
        .map(|entry| entry.expect("a folder entry").path())
        .filter(|path| path.join("Cargo.toml").is_file())
        .filter_map(|path| Some(path.file_name()?.to_str()?.to_string()))
        .collect();
    let listed: BTreeSet<String> = PROVIDERS.iter().map(|(f, _)| (*f).to_string()).collect();

    assert_eq!(
        folders, listed,
        "add a new provider to PROVIDERS in this test, so that its documentation is checked"
    );
}

#[test]
fn every_kind_and_setting_of_a_provider_is_documented() {
    let mut problems = Vec::new();
    for (folder, provider) in PROVIDERS {
        let path = format!("providers/{folder}/docs/index.md");
        let Ok(page) = fs::read_to_string(repository().join(&path)) else {
            problems.push(format!("{path} is missing"));
            continue;
        };
        let mut registry = Registry::default();
        provider.register(&mut registry).expect("free kinds");
        problems.extend(
            undocumented(&registry, &page)
                .into_iter()
                .map(|problem| format!("{path}: {problem}")),
        );
    }
    assert!(problems.is_empty(), "\n{}", problems.join("\n"));
}

/// What the page of a provider does not say about what it registers.
fn undocumented(registry: &Registry, page: &str) -> Vec<String> {
    let mut problems = Vec::new();
    let mut headings = BTreeSet::new();

    for (what, kind) in registry.kinds() {
        let mut title = what.to_string();
        title[..1].make_ascii_uppercase();
        let heading = format!("## {title}: `{kind}`");
        headings.insert(heading.clone());

        let Some(section) = section(page, &heading) else {
            problems.push(format!("needs a section '{heading}'"));
            continue;
        };
        let example = format!("kind: {kind}");
        if !yaml_blocks(section)
            .iter()
            .any(|block| block.contains(&example))
        {
            problems.push(format!("'{heading}' needs a yaml example with '{example}'"));
        }
        match accepted_keys(registry, what, kind) {
            Ok(keys) => problems.extend(
                keys.iter()
                    .filter(|key| !section.contains(&format!("`{key}`")))
                    .map(|key| format!("'{heading}' does not describe the setting `{key}`")),
            ),
            Err(problem) => problems.push(problem),
        }
    }

    for line in page.lines() {
        let described = line.starts_with("## ") && line.contains(": `");
        if described && !headings.contains(line) {
            problems.push(format!(
                "'{line}' describes something the provider does not offer"
            ));
        }
    }
    if section(page, LIMITS).is_none() {
        problems.push(format!("needs a section '{LIMITS}'"));
    }
    problems
}

/// The text under a second level heading.
fn section<'a>(page: &'a str, heading: &str) -> Option<&'a str> {
    let start = page.find(&format!("\n{heading}\n"))? + heading.len() + 2;
    let rest = &page[start..];
    Some(rest.find("\n## ").map_or(rest, |end| &rest[..end]))
}

/// The settings a component accepts, as it names them when given one it does not have.
fn accepted_keys(registry: &Registry, what: &str, kind: &str) -> Result<Vec<String>, String> {
    let settings = Settings::new(serde_json::json!({ PROBE: null }));
    let refusal = match what {
        "source" => registry.create_source(kind, &settings).err(),
        "check" => registry.create_check(kind, &settings).err(),
        "record check" => registry.create_record_check(kind, &settings, &[]).err(),
        "output" => registry.create_output(kind, &settings).err(),
        "notifier" => registry.create_notifier(kind, &settings).err(),
        other => {
            return Err(format!(
                "this test does not know the extension point {other}"
            ));
        }
    };
    let unknown = format!("unknown field `{PROBE}`");
    match refusal {
        Some(Error::Config(message)) if message.contains(&unknown) => Ok(message
            .split(&unknown)
            .nth(1)
            .unwrap_or_default()
            .split('`')
            .skip(1)
            .step_by(2)
            .map(String::from)
            .collect()),
        _ => Err(format!(
            "{what} `{kind}` accepts unknown settings: \
             add #[serde(deny_unknown_fields)] to its settings type"
        )),
    }
}

/// The contents of the fenced blocks marked exactly `yaml`. `yaml ignore` marks an example that
/// is not meant to work as it stands.
fn yaml_blocks(text: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut block: Option<String> = None;
    for line in text.lines() {
        match &mut block {
            Some(content) if line.trim() == "```" => {
                blocks.push(std::mem::take(content));
                block = None;
            }
            Some(content) => {
                content.push_str(line);
                content.push('\n');
            }
            None if line.trim() == "```yaml" => block = Some(String::new()),
            None => {}
        }
    }
    blocks
}

fn markdown_files(dir: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.expect("a folder entry").path();
        if path.is_dir() {
            markdown_files(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "md") {
            found.push(path);
        }
    }
}

/// A pipeline file for an example: the example itself, or the base with the example's parts.
fn pipeline_file(example: &str) -> Result<Value, String> {
    let value: Value = oneyaml::from_str(example).map_err(|e| e.to_string())?;
    let fragment = match value {
        Value::Sequence(checks) => Mapping::from_iter([("checks".into(), checks.into())]),
        Value::Mapping(map) => map,
        other => return Err(format!("not a mapping or a list of checks: {other:?}")),
    };
    if fragment.get_str("pipelines").is_some() {
        return Ok(Value::Mapping(fragment));
    }

    let mut pipeline: Value = oneyaml::from_str(BASE).expect("the base pipeline");
    for (key, part) in fragment {
        let place = match key.as_str() {
            Some("source" | "sinks" | "notifiers" | "processing" | "targets" | "state_file") => {
                &mut pipeline
            }
            Some("checks") => pipeline
                .get_mut("targets")
                .and_then(Value::as_sequence_mut)
                .and_then(|targets| targets.get_mut(0))
                .expect("the base target"),
            _ => return Err(format!("unknown part of a pipeline: {key:?}")),
        };
        place.as_mapping_mut().expect("a mapping").insert(key, part);
    }
    Ok(Value::Mapping(Mapping::from_iter([
        ("version".into(), 1.into()),
        ("pipelines".into(), Value::Sequence(vec![pipeline].into())),
    ])))
}

/// Builds every pipeline of an example, without reading any record.
async fn accept(engine: &Engine, example: &str) -> Result<(), String> {
    let file = pipeline_file(example)?;
    // A file source needs its file.
    for pipeline in file["pipelines"].as_sequence().into_iter().flatten() {
        if pipeline["source"]["kind"].as_str() == Some("file")
            && let Some(path) = pipeline["source"]["path"].as_str()
            && Path::new(path).is_relative()
        {
            fs::write(path, "").map_err(|e| format!("{path}: {e}"))?;
        }
        // A psi_drift check needs its baseline, with the field it names.
        let checks = pipeline["targets"]
            .as_sequence()
            .into_iter()
            .flatten()
            .flat_map(|target| target["checks"].as_sequence().into_iter().flatten());
        for check in checks {
            let config = &check["config"];
            if check["kind"].as_str() == Some("psi_drift")
                && let (Some(path), Some(field)) = (
                    config["baseline"].as_str(),
                    config["baseline_field"].as_str(),
                )
                && Path::new(path).is_relative()
            {
                let baseline = serde_json::json!({
                    "schema_version": 1,
                    "kind": "dqstream.baseline",
                    "fields": { field: { "type": "numeric", "edges": [0], "counts": [1, 1] } },
                });
                if let Some(folder) = Path::new(path).parent() {
                    fs::create_dir_all(folder).map_err(|e| format!("{path}: {e}"))?;
                }
                fs::write(path, baseline.to_string()).map_err(|e| format!("{path}: {e}"))?;
            }
        }
    }
    let text = oneyaml::to_string(&file).map_err(|e| e.to_string())?;
    fs::write("pipelines.yaml", text).map_err(|e| e.to_string())?;
    let file = load_pipelines("pipelines.yaml").map_err(|e| e.to_string())?;

    // Cancelled from the start: the pipelines are built, and stop before reading anything.
    let cancel = CancellationToken::new();
    cancel.cancel();
    let running = engine.start(&file, &cancel).map_err(|e| e.to_string())?;
    if running.len() != file.pipelines.len() {
        return Err("not every pipeline could be built".to_string());
    }
    for (name, handle) in running {
        handle
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| format!("{name}: {e}"))?;
    }
    Ok(())
}

/// The only test here that changes the working directory; the others use full paths.
#[tokio::test]
async fn every_configuration_example_is_accepted() {
    let root = repository().canonicalize().expect("the repository");
    let mut pages = vec![root.join("README.md")];
    markdown_files(&root.join("docs"), &mut pages);
    for (folder, _) in PROVIDERS {
        markdown_files(
            &root.join("providers").join(folder).join("docs"),
            &mut pages,
        );
    }

    let work = std::env::temp_dir().join(format!("dqstream-docs-{}", std::process::id()));
    fs::create_dir_all(&work).expect("a temporary folder");
    std::env::set_current_dir(&work).expect("a temporary folder");

    let engine = Engine::builder()
        .provider(&StandardProvider)
        .provider(&KafkaProvider)
        // Examples take their passwords from variables, which need not be set here.
        .variables(|_| Some("example".to_string()))
        .build()
        .expect("an engine");
    let mut problems = Vec::new();
    let mut examples = 0;
    for page in pages {
        for (number, example) in yaml_blocks(&read(&page)).iter().enumerate() {
            examples += 1;
            if let Err(problem) = accept(&engine, example).await {
                let name = page.strip_prefix(&root).unwrap_or(&page).display();
                problems.push(format!("{name}, yaml example {}: {problem}", number + 1));
            }
        }
    }
    let _ = fs::remove_dir_all(&work);

    assert!(examples > 0, "no example found");
    assert!(problems.is_empty(), "\n{}", problems.join("\n"));
}
