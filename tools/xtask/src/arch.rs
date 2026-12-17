// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Checks the extension model of `docs/standards.md`: providers are compiled in,
//! never loaded at run time, and neither the SDK nor the core depends on one.

use std::{fs, path::Path};

use toml::{Table, Value};

/// Where a developer who hits one of these errors finds the reason.
const RULE: &str = "see docs/standards.md, \"Extension model\"";

/// Library types that exist to be loaded or linked by something else at run time.
const LOADABLE: [&str; 3] = ["cdylib", "dylib", "staticlib"];

/// Verifies the workspace under `root` and returns every violation at once.
///
/// # Arguments
///
/// * `root` - the folder of the workspace.
pub(crate) fn check(root: &Path) -> Result<(), String> {
    let workspace = read(&root.join("Cargo.toml"))?;
    let mut violations = check_root(&workspace);

    let members = workspace
        .get("workspace")
        .and_then(|w| w.get("members"))
        .and_then(Value::as_array)
        .ok_or("Cargo.toml: workspace.members is missing")?;
    let mut manifests = Vec::new();
    for member in members.iter().filter_map(Value::as_str) {
        manifests.push((member, read(&root.join(member).join("Cargo.toml"))?));
    }
    let providers: Vec<&str> = manifests
        .iter()
        .filter(|(member, _)| member.starts_with("providers/"))
        .filter_map(|(_, manifest)| manifest.get("package")?.get("name")?.as_str())
        .collect();
    for (member, manifest) in &manifests {
        violations.extend(check_member(member, manifest));
        violations.extend(check_dependencies(member, manifest, &providers));
    }

    if violations.is_empty() {
        Ok(())
    } else {
        Err(format!("{}\n{RULE}", violations.join("\n")))
    }
}

/// Reads a `Cargo.toml`.
///
/// # Arguments
///
/// * `path` - the manifest file.
fn read(path: &Path) -> Result<Table, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    text.parse().map_err(|e| format!("{}: {e}", path.display()))
}

/// Refuses a workspace that no longer forbids unsafe code.
///
/// # Arguments
///
/// * `manifest` - the workspace's `Cargo.toml`.
fn check_root(manifest: &Table) -> Vec<String> {
    let unsafe_code = manifest
        .get("workspace")
        .and_then(|w| w.get("lints"))
        .and_then(|l| l.get("rust"))
        .and_then(|r| r.get("unsafe_code"))
        .and_then(Value::as_str);
    if unsafe_code == Some("forbid") {
        Vec::new()
    } else {
        vec!["Cargo.toml: workspace.lints.rust.unsafe_code must stay \"forbid\"".to_string()]
    }
}

/// Refuses a crate that opts out of the lints or could be loaded at run time.
///
/// # Arguments
///
/// * `member` - folder of the crate, as the workspace lists it.
/// * `manifest` - its `Cargo.toml`.
fn check_member(member: &str, manifest: &Table) -> Vec<String> {
    let mut violations = Vec::new();

    let inherits = manifest
        .get("lints")
        .and_then(|l| l.get("workspace"))
        .and_then(Value::as_bool);
    if inherits != Some(true) {
        violations.push(format!(
            "{member}: add `[lints] workspace = true`, so that `unsafe` stays forbidden"
        ));
    }

    let crate_types = manifest
        .get("lib")
        .and_then(|l| l.get("crate-type"))
        .and_then(Value::as_array);
    for kind in crate_types.into_iter().flatten().filter_map(Value::as_str) {
        if LOADABLE.contains(&kind) {
            violations.push(format!(
                "{member}: crate-type \"{kind}\" is not allowed; providers are compiled into the binary"
            ));
        }
    }

    violations
}

/// The SDK and the core must work with any provider, so they may not know one.
///
/// # Arguments
///
/// * `member` - folder of the crate; only the SDK and the core are restricted.
/// * `manifest` - its `Cargo.toml`.
/// * `providers` - package names of the provider crates.
fn check_dependencies(member: &str, manifest: &Table, providers: &[&str]) -> Vec<String> {
    if member != "sdk" && !member.starts_with("core/") {
        return Vec::new();
    }
    // The tables of `[target.'cfg(..)'.dependencies]` count as much as the plain ones.
    let platforms = manifest
        .get("target")
        .and_then(Value::as_table)
        .into_iter()
        .flat_map(|targets| targets.values().filter_map(Value::as_table));
    std::iter::once(manifest)
        .chain(platforms)
        .flat_map(|table| {
            ["dependencies", "build-dependencies"]
                .iter()
                .filter_map(|section| table.get(*section)?.as_table())
        })
        .flatten()
        .filter_map(|(key, value)| {
            // A renamed dependency gives the real crate in `package`.
            let name = value.get("package").and_then(Value::as_str).unwrap_or(key);
            providers
                .contains(&name)
                .then(|| format!("{member}: must not depend on the provider \"{name}\""))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{check, check_dependencies, check_member, check_root};

    #[test]
    fn this_repository_follows_the_model() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert_eq!(check(&root), Ok(()));
    }

    #[test]
    fn a_loadable_library_is_rejected() {
        let manifest = "[lib]\ncrate-type = [\"cdylib\"]\n[lints]\nworkspace = true"
            .parse()
            .expect("valid TOML");
        let violations = check_member("providers/x", &manifest);
        assert_eq!(violations.len(), 1);
        assert!(violations[0].contains("cdylib"));
    }

    #[test]
    fn a_platform_specific_dependency_on_a_provider_is_rejected() {
        let manifest = "[target.'cfg(unix)'.dependencies]\nprovider-kafka = \"1\"\n\
             [target.'cfg(windows)'.build-dependencies]\nprovider-kafka = \"1\""
            .parse()
            .expect("valid TOML");
        let providers = ["provider-kafka"];
        assert_eq!(check_dependencies("sdk", &manifest, &providers).len(), 2);
    }

    #[test]
    fn a_crate_that_skips_the_workspace_lints_is_rejected() {
        let manifest = "[package]\nname = \"x\"".parse().expect("valid TOML");
        assert_eq!(check_member("providers/x", &manifest).len(), 1);
    }

    #[test]
    fn a_core_crate_that_depends_on_a_provider_is_rejected() {
        let manifest = "[dependencies]\nkafka = { package = \"provider-kafka\", path = \"x\" }"
            .parse()
            .expect("valid TOML");
        let providers = ["provider-kafka"];
        assert_eq!(
            check_dependencies("core/server", &manifest, &providers).len(),
            1
        );
        assert_eq!(check_dependencies("sdk", &manifest, &providers).len(), 1);
        assert_eq!(
            check_dependencies("bin/dqstream", &manifest, &providers),
            Vec::<String>::new()
        );
    }

    #[test]
    fn weakening_the_unsafe_lint_is_rejected() {
        let manifest = "[workspace.lints.rust]\nunsafe_code = \"warn\""
            .parse()
            .expect("valid TOML");
        assert_eq!(check_root(&manifest).len(), 1);
    }
}
