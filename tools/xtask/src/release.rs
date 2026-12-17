// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The steps of a release that change or check files, see `docs/releasing.md`. Publishing is
//! done by `.github/workflows/release.yml`.

use std::{fmt::Write as _, fs, path::Path, process::Command};

/// The line of `CHANGELOG.md` below which releases are listed, newest first.
const MARKER: &str = "<!-- releases -->";

/// What `release` accepts.
pub(crate) const USAGE: &str = "usage: cargo xtask release <step>
  prepare <patch|minor|major|X.Y.Z>   set the version and add its changelog entry
  verify <X.Y.Z>                      fail unless this version is ready to be published
  notes <X.Y.Z>                       print the changelog entry of a version";

/// A version without a pre-release part.
type Version = (u64, u64, u64);

/// Runs one release step.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `args` - what follows `release` on the command line.
///
/// # Errors
///
/// Returns why the step could not be done; nothing is changed then, unless `cargo` itself fails
/// while updating the lock file.
pub(crate) fn run(root: &Path, args: &[String]) -> Result<(), String> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["prepare", wanted] => prepare(root, wanted),
        ["verify", version] => verify(root, version),
        ["notes", version] => {
            let changelog = read(&root.join("CHANGELOG.md"))?;
            let notes = section(&changelog, parse(version)?)
                .ok_or_else(|| format!("CHANGELOG.md has no entry for {version}"))?;
            println!("{notes}");
            Ok(())
        }
        _ => Err(USAGE.to_string()),
    }
}

/// Writes the new version to the manifest, the lock file and the changelog.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `wanted` - `patch`, `minor`, `major` or the version itself.
fn prepare(root: &Path, wanted: &str) -> Result<(), String> {
    let manifest_path = root.join("Cargo.toml");
    let changelog_path = root.join("CHANGELOG.md");
    let manifest = read(&manifest_path)?;
    let changelog = read(&changelog_path)?;

    let version = next(current(&manifest)?, wanted)?;
    let name = written(version);
    if section(&changelog, version).is_some() || tagged(root, &name)? {
        return Err(format!("{name} has been released or prepared already"));
    }

    let since = git(
        root,
        &["describe", "--tags", "--abbrev=0", "--match", "v[0-9]*"],
    )
    .ok();
    let range = since
        .as_ref()
        .map_or_else(|| "HEAD".to_string(), |tag| format!("{}..HEAD", tag.trim()));
    let subjects = git(root, &["log", "--format=%s", &range])?;
    let date = output(Command::new("date").args(["-u", "+%F"]))?;

    let changelog = insert(
        &changelog,
        &entry(&name, date.trim(), &subjects.lines().collect::<Vec<_>>()),
    )?;
    let manifest = set(&manifest, version)?;
    fs::write(&changelog_path, changelog).map_err(|e| format!("CHANGELOG.md: {e}"))?;
    fs::write(&manifest_path, manifest).map_err(|e| format!("Cargo.toml: {e}"))?;

    // Only the versions of this repository's crates change.
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    output(
        Command::new(cargo)
            .args(["update", "--workspace"])
            .current_dir(root),
    )?;

    println!(
        "Prepared {name}. Now:
  1. edit its entry in CHANGELOG.md, for the people who upgrade
  2. ./dqdev all
  3. open a pull request named 'chore: release {name}' and merge it
  4. start the Release workflow on main with version {name}"
    );
    Ok(())
}

/// Fails unless `version` is the one in the manifest, has a changelog entry and no tag.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `version` - as given to the release workflow, without a `v`.
fn verify(root: &Path, version: &str) -> Result<(), String> {
    let wanted = parse(version)?;
    let have = current(&read(&root.join("Cargo.toml"))?)?;
    if wanted != have {
        return Err(format!(
            "Cargo.toml has version {}, not {version}; prepare the release first",
            written(have)
        ));
    }
    if section(&read(&root.join("CHANGELOG.md"))?, wanted).is_none() {
        return Err(format!("CHANGELOG.md has no entry for {version}"));
    }
    if tagged(root, version)? {
        return Err(format!("the tag v{version} exists already"));
    }
    println!("{version} can be released");
    Ok(())
}

/// Reads `X.Y.Z`.
///
/// # Arguments
///
/// * `text` - three numbers joined by dots.
fn parse(text: &str) -> Result<Version, String> {
    let mut parts = text.split('.').map(str::parse::<u64>);
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch)), None) => Ok((major, minor, patch)),
        _ => Err(format!("'{text}' is not a version like 1.2.3")),
    }
}

/// The version as `X.Y.Z`.
///
/// # Arguments
///
/// * `version` - major, minor and patch.
fn written(version: Version) -> String {
    let (major, minor, patch) = version;
    format!("{major}.{minor}.{patch}")
}

/// The version that `wanted` asks for.
///
/// # Arguments
///
/// * `current` - the version in the manifest.
/// * `wanted` - `patch`, `minor`, `major` or a version not below the current one.
fn next(current: Version, wanted: &str) -> Result<Version, String> {
    let (major, minor, patch) = current;
    Ok(match wanted {
        "patch" => (major, minor, patch + 1),
        "minor" => (major, minor + 1, 0),
        "major" => (major + 1, 0, 0),
        exact => {
            let version = parse(exact)?;
            if version < current {
                return Err(format!(
                    "{exact} is older than the current {}",
                    written(current)
                ));
            }
            version
        }
    })
}

/// The line of the manifest that holds the version of the workspace.
///
/// # Arguments
///
/// * `manifest` - the workspace's `Cargo.toml`.
fn version_line(manifest: &str) -> Result<&str, String> {
    manifest
        .split_once("[workspace.package]")
        .and_then(|(_, rest)| {
            rest.lines()
                .take_while(|line| !line.starts_with('['))
                .find(|line| line.starts_with("version = \""))
        })
        .ok_or_else(|| "Cargo.toml has no version in [workspace.package]".to_string())
}

/// The version in the manifest.
///
/// # Arguments
///
/// * `manifest` - the workspace's `Cargo.toml`.
fn current(manifest: &str) -> Result<Version, String> {
    parse(
        version_line(manifest)?
            .split('"')
            .nth(1)
            .unwrap_or_default(),
    )
}

/// The manifest with another version.
///
/// # Arguments
///
/// * `manifest` - the workspace's `Cargo.toml`.
/// * `version` - the new one.
fn set(manifest: &str, version: Version) -> Result<String, String> {
    let line = version_line(manifest)?;
    let replaced = format!("[workspace.package]\nversion = \"{}\"", written(version));
    Ok(manifest.replacen(&format!("[workspace.package]\n{line}"), &replaced, 1))
}

/// The changelog entry of a release, from the subjects of its commits. Commits that change
/// nothing for users (`docs`, `test`, `ci`, `chore`) are left out.
///
/// # Arguments
///
/// * `version` - of the release.
/// * `date` - as `YYYY-MM-DD`.
/// * `subjects` - in the form of Conventional Commits, newest first.
fn entry(version: &str, date: &str, subjects: &[&str]) -> String {
    let mut groups: [(&str, Vec<&str>); 4] = [
        ("Breaking changes", Vec::new()),
        ("Added", Vec::new()),
        ("Fixed", Vec::new()),
        ("Changed", Vec::new()),
    ];
    for subject in subjects {
        let Some((prefix, text)) = subject.split_once(": ") else {
            continue;
        };
        let kind = prefix.split(['(', '!']).next().unwrap_or_default();
        let group = match kind {
            _ if prefix.ends_with('!') => 0,
            "feat" => 1,
            "fix" => 2,
            "perf" | "refactor" => 3,
            _ => continue,
        };
        groups[group].1.push(text);
    }

    let mut entry = format!("## [{version}] - {date}\n");
    for (title, changes) in groups.iter().filter(|(_, changes)| !changes.is_empty()) {
        // Writing to a `String` cannot fail.
        let _ = write!(entry, "\n### {title}\n\n");
        for change in changes {
            let _ = writeln!(entry, "- {change}");
        }
    }
    if groups.iter().all(|(_, changes)| changes.is_empty()) {
        entry.push_str("\nNo changes for users.\n");
    }
    entry
}

/// The changelog with `entry` as its newest release.
///
/// # Arguments
///
/// * `changelog` - the text of `CHANGELOG.md`.
/// * `entry` - what [`entry`] wrote.
fn insert(changelog: &str, entry: &str) -> Result<String, String> {
    let (head, releases) = changelog
        .split_once(MARKER)
        .ok_or_else(|| format!("CHANGELOG.md needs the line {MARKER}"))?;
    let releases = releases.trim_start_matches('\n');
    let gap = if releases.is_empty() { "" } else { "\n" };
    Ok(format!("{head}{MARKER}\n\n{entry}{gap}{releases}"))
}

/// What the changelog says about a version, without its heading.
///
/// # Arguments
///
/// * `changelog` - the text of `CHANGELOG.md`.
/// * `version` - of the release.
fn section(changelog: &str, version: Version) -> Option<&str> {
    let heading = format!("## [{}]", written(version));
    let start = changelog.find(&heading)?;
    let rest = &changelog[start..];
    let body = &rest[rest.find('\n')?..];
    Some(body.find("\n## ").map_or(body, |end| &body[..end]).trim())
}

/// Whether the repository has the tag of a version.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `version` - without a `v`.
fn tagged(root: &Path, version: &str) -> Result<bool, String> {
    let tags = git(root, &["tag", "--list", &format!("v{version}")])?;
    Ok(!tags.trim().is_empty())
}

/// What a git command prints.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `args` - the arguments of git.
fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    // In the dev container the files belong to another user.
    output(
        Command::new("git")
            .args(["-c", "safe.directory=*", "-C"])
            .arg(root)
            .args(args),
    )
}

/// What a command prints, if it succeeds.
///
/// # Arguments
///
/// * `command` - ready to run.
fn output(command: &mut Command) -> Result<String, String> {
    let out = command
        .output()
        .map_err(|e| format!("could not start {command:?}: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "{command:?} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// Reads a file of the repository.
///
/// # Arguments
///
/// * `path` - the file.
fn read(path: &Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::{current, entry, insert, next, section, set};

    const MANIFEST: &str = "[workspace]\n\n[workspace.package]\nversion = \"0.1.0\"\n\
                            edition = \"2024\"\n\n[workspace.dependencies]\n\
                            serde = { version = \"1\" }\n";

    #[test]
    fn raises_the_version_of_the_workspace_only() {
        assert_eq!(current(MANIFEST), Ok((0, 1, 0)));
        for (wanted, expected) in [
            ("patch", (0, 1, 1)),
            ("minor", (0, 2, 0)),
            ("major", (1, 0, 0)),
            ("0.1.0", (0, 1, 0)),
        ] {
            assert_eq!(next((0, 1, 0), wanted), Ok(expected), "{wanted}");
        }
        assert!(next((0, 2, 0), "0.1.9").is_err());
        assert!(next((0, 2, 0), "v1").is_err());

        let raised = set(MANIFEST, (0, 2, 0)).expect("a version line");
        assert_eq!(raised, MANIFEST.replace("\"0.1.0\"", "\"0.2.0\""));
    }

    #[test]
    fn lists_what_matters_to_users_by_kind() {
        let text = entry(
            "0.2.0",
            "2027-01-05",
            &[
                "feat(kafka): TLS (#1)",
                "docs: a page",
                "fix: a race",
                "feat!: a new result format",
                "Merge branch 'main'",
            ],
        );

        assert_eq!(
            text,
            "## [0.2.0] - 2027-01-05\n\n### Breaking changes\n\n- a new result format\n\
             \n### Added\n\n- TLS (#1)\n\n### Fixed\n\n- a race\n"
        );
    }

    #[test]
    fn puts_the_newest_release_first_and_reads_it_back() {
        let empty = "# Changelog\n\n<!-- releases -->\n";
        let first = insert(empty, &entry("0.1.0", "d", &["feat: one"])).expect("a marker");
        let second = insert(&first, &entry("0.2.0", "d", &["ci: two"])).expect("a marker");

        assert!(second.find("[0.2.0]") < second.find("[0.1.0]"), "{second}");
        assert_eq!(section(&second, (0, 2, 0)), Some("No changes for users."));
        assert_eq!(section(&second, (0, 1, 0)), Some("### Added\n\n- one"));
        assert_eq!(section(&second, (0, 3, 0)), None);
        assert!(insert("# Changelog\n", "x").is_err());
    }
}
