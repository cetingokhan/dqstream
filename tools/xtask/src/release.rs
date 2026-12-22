// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The steps of a release that change or check files, see `docs/releasing.md`. Publishing is
//! done by `.github/workflows/release.yml`.

use std::{
    cmp::Ordering,
    fmt::{self, Write as _},
    fs,
    path::Path,
    process::Command,
};

/// The line of `CHANGELOG.md` below which releases are listed, newest first.
const MARKER: &str = "<!-- releases -->";

/// The Helm chart, whose version and `appVersion` are the version of the workspace.
const CHART: &str = "deploy/helm/dqstream/Chart.yaml";

/// What `release` accepts.
pub(crate) const USAGE: &str = "usage: cargo xtask release <step>
  prepare <patch|minor|major|VERSION>   set the version and add its changelog entry
  verify <VERSION>                      fail unless this version is ready to be published
  notes <VERSION>                       print the changelog entry of a version
  plan <VERSION>                        print how a version is published: prerelease, image tags

A VERSION is X.Y.Z, or X.Y.Z-rc.N for a release candidate.";

/// A version: `X.Y.Z`, or `X.Y.Z-rc.N` for a prerelease, which comes before `X.Y.Z`. Build
/// metadata (`+...`) is refused, because the tag of an image cannot hold it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Version {
    /// Major, minor and patch.
    core: (u64, u64, u64),
    /// What follows the hyphen, split at the dots; empty for a final version.
    pre: Vec<Identifier>,
}

/// One dot-separated part of a prerelease. Semantic Versioning puts numbers before words, numbers
/// by value and words by their bytes, which the order of the variants and of their contents gives.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Identifier {
    /// Digits only, without a leading zero.
    Number(u64),
    /// Letters, digits and hyphens, at least one of them not a digit.
    Word(String),
}

impl Version {
    /// Whether this version comes before the final version it leads up to.
    fn is_prerelease(&self) -> bool {
        !self.pre.is_empty()
    }

    /// The final version that this one leads up to; a final version is its own.
    fn release(&self) -> Self {
        Self {
            core: self.core,
            pre: Vec::new(),
        }
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.core
            .cmp(&other.core)
            .then_with(|| match (self.pre.is_empty(), other.pre.is_empty()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => self.pre.cmp(&other.pre),
            })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (major, minor, patch) = self.core;
        write!(f, "{major}.{minor}.{patch}")?;
        for (position, part) in self.pre.iter().enumerate() {
            write!(f, "{}{part}", if position == 0 { '-' } else { '.' })?;
        }
        Ok(())
    }
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(number) => write!(f, "{number}"),
            Self::Word(word) => f.write_str(word),
        }
    }
}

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
            let notes = section(&changelog, &parse(version)?)
                .ok_or_else(|| format!("CHANGELOG.md has no entry for {version}"))?;
            println!("{notes}");
            Ok(())
        }
        ["plan", version] => {
            print!("{}", plan(&parse(version)?));
            Ok(())
        }
        _ => Err(USAGE.to_string()),
    }
}

/// How a version is published, as the lines `name=value` that a workflow can append to its output
/// file: whether it is a prerelease, and the tags of its image, separated by spaces.
///
/// # Arguments
///
/// * `version` - to be published.
fn plan(version: &Version) -> String {
    format!(
        "prerelease={}\ntags={}\n",
        version.is_prerelease(),
        image_tags(version).join(" ")
    )
}

/// The tags that the image of a version is published under: its own, and for a final version also
/// `X.Y`, which follows the newest patch. There is no `latest`: before 1.0 a minor version may
/// break a configuration, and a tag that moves to it would take people across without asking.
///
/// # Arguments
///
/// * `version` - to be published.
fn image_tags(version: &Version) -> Vec<String> {
    let mut tags = vec![version.to_string()];
    if !version.is_prerelease() {
        let (major, minor, _) = version.core;
        tags.push(format!("{major}.{minor}"));
    }
    tags
}

/// Writes the new version to the manifest, the lock file, the Helm chart and the changelog.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `wanted` - `patch`, `minor`, `major` or the version itself.
fn prepare(root: &Path, wanted: &str) -> Result<(), String> {
    let manifest_path = root.join("Cargo.toml");
    let changelog_path = root.join("CHANGELOG.md");
    let chart_path = root.join(CHART);
    let manifest = read(&manifest_path)?;
    let changelog = read(&changelog_path)?;
    let chart = read(&chart_path)?;

    let version = next(&current(&manifest)?, wanted)?;
    let name = version.to_string();
    if section(&changelog, &version).is_some() || tagged(root, &name)? {
        return Err(format!("{name} has been released or prepared already"));
    }
    after_release(root, &version)?;

    // What a reader of the entry needs: for a final version everything since the last final
    // version, candidates included; for a candidate, what is new since the last tag.
    let mut describe = vec!["describe", "--tags", "--abbrev=0", "--match", "v[0-9]*"];
    if !version.is_prerelease() {
        describe.extend(["--exclude", "v*-*"]);
    }
    let since = git(root, &describe).ok();
    let range = since
        .as_ref()
        .map_or_else(|| "HEAD".to_string(), |tag| format!("{}..HEAD", tag.trim()));
    let subjects = git(root, &["log", "--format=%s", &range])?;
    let date = output(Command::new("date").args(["-u", "+%F"]))?;

    let changelog = insert(
        &changelog,
        &entry(&name, date.trim(), &subjects.lines().collect::<Vec<_>>()),
    )?;
    let manifest = set(&manifest, &version)?;
    let chart = set_chart(&chart, &version)?;
    fs::write(&chart_path, chart).map_err(|e| format!("{CHART}: {e}"))?;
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
  3. open a pull request named 'chore: release {name}'
  4. start the Release workflow with version {name}: as a dry run (the default) on the branch of
     the pull request, then for real on main once it is merged"
    );
    Ok(())
}

/// Sets the version of the chart and of the program it installs, which are the same.
///
/// # Arguments
///
/// * `chart` - the chart's `Chart.yaml`.
/// * `version` - of the release.
///
/// # Errors
///
/// Returns an error unless there is exactly one `version` and one `appVersion` line.
fn set_chart(chart: &str, version: &Version) -> Result<String, String> {
    let mut found = (0, 0);
    let mut result = String::with_capacity(chart.len());
    for line in chart.split_inclusive('\n') {
        let end = &line[line.trim_end().len()..];
        if line.starts_with("version:") {
            found.0 += 1;
            let _ = write!(result, "version: {version}{end}");
        } else if line.starts_with("appVersion:") {
            found.1 += 1;
            let _ = write!(result, "appVersion: \"{version}\"{end}");
        } else {
            result.push_str(line);
        }
    }
    if found == (1, 1) {
        Ok(result)
    } else {
        Err(format!(
            "{CHART} needs one `version` and one `appVersion` line"
        ))
    }
}

/// Fails unless `version` is the one in the manifest and the chart, has a changelog entry and no
/// tag, and does not come after its own release.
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
            "Cargo.toml has version {have}, not {version}; prepare the release first"
        ));
    }
    let chart = read(&root.join(CHART))?;
    if set_chart(&chart, &wanted)? != chart {
        return Err(format!(
            "{CHART} is not at version {version}; prepare the release first"
        ));
    }
    if section(&read(&root.join("CHANGELOG.md"))?, &wanted).is_none() {
        return Err(format!("CHANGELOG.md has no entry for {version}"));
    }
    if tagged(root, version)? {
        return Err(format!("the tag v{version} exists already"));
    }
    after_release(root, &wanted)?;
    let kind = if wanted.is_prerelease() {
        " as a prerelease"
    } else {
        ""
    };
    println!("{version} can be released{kind}");
    Ok(())
}

/// Fails if `version` is a prerelease of a version that has been released: a candidate that comes
/// after its release would be older than what people run.
///
/// # Arguments
///
/// * `root` - the folder of the repository.
/// * `version` - to be released.
fn after_release(root: &Path, version: &Version) -> Result<(), String> {
    let release = version.release();
    if version.is_prerelease() && tagged(root, &release.to_string())? {
        return Err(format!(
            "{release} has been released already; {version} would come after it"
        ));
    }
    Ok(())
}

/// Reads `X.Y.Z`, or `X.Y.Z-rc.N` with any prerelease label of Semantic Versioning.
///
/// # Arguments
///
/// * `text` - a version written the way [`Version`] writes it, so that what a workflow turns into
///   a tag is exactly what was checked.
fn parse(text: &str) -> Result<Version, String> {
    let invalid = || format!("'{text}' is not a version like 1.2.3 or 1.2.3-rc.1");
    let (core, pre) = match text.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (text, None),
    };
    let numbers: Vec<Option<u64>> = core.split('.').map(number).collect();
    let &[Some(major), Some(minor), Some(patch)] = numbers.as_slice() else {
        return Err(invalid());
    };
    let pre = match pre {
        Some(pre) => pre
            .split('.')
            .map(identifier)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?,
        None => Vec::new(),
    };
    let version = Version {
        core: (major, minor, patch),
        pre,
    };
    // A leading zero or a plus sign is read by Rust, but written differently by `Display`.
    if version.to_string() == text {
        Ok(version)
    } else {
        Err(invalid())
    }
}

/// A number of digits only, which `str::parse` is not: it also takes a leading `+`.
///
/// # Arguments
///
/// * `text` - what should be a number.
fn number(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// One part of a prerelease.
///
/// # Arguments
///
/// * `text` - letters, digits and hyphens; a number if it has digits only, which have to fit one.
fn identifier(text: &str) -> Option<Identifier> {
    if text.is_empty() {
        return None;
    }
    if text.bytes().all(|byte| byte.is_ascii_digit()) {
        return text.parse().ok().map(Identifier::Number);
    }
    text.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        .then(|| Identifier::Word(text.to_string()))
}

/// The version that `wanted` asks for.
///
/// # Arguments
///
/// * `current` - the version in the manifest.
/// * `wanted` - `patch`, `minor`, `major` or a version not below the current one. The manifest
///   holds a version before it is released, so a candidate of it is not below it.
fn next(current: &Version, wanted: &str) -> Result<Version, String> {
    if current.is_prerelease() && matches!(wanted, "patch" | "minor" | "major") {
        return Err(format!(
            "Cargo.toml has the prerelease {current}; name the version to prepare, such as {}",
            current.release()
        ));
    }
    let (major, minor, patch) = current.core;
    let raised = |core| Version {
        core,
        pre: Vec::new(),
    };
    Ok(match wanted {
        "patch" => raised((major, minor, patch + 1)),
        "minor" => raised((major, minor + 1, 0)),
        "major" => raised((major + 1, 0, 0)),
        exact => {
            let version = parse(exact)?;
            let candidate_of_current = version.is_prerelease() && version.release() == *current;
            if version < *current && !candidate_of_current {
                return Err(format!("{exact} is older than the current {current}"));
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
fn set(manifest: &str, version: &Version) -> Result<String, String> {
    let line = version_line(manifest)?;
    let replaced = format!("[workspace.package]\nversion = \"{version}\"");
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

/// What the changelog says about a version, without its heading. A candidate has an entry of its
/// own, apart from the one of its final version.
///
/// # Arguments
///
/// * `changelog` - the text of `CHANGELOG.md`.
/// * `version` - of the release.
fn section<'a>(changelog: &'a str, version: &Version) -> Option<&'a str> {
    let heading = format!("## [{version}]");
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
    use std::path::Path;

    use super::{
        CHART, Version, current, entry, image_tags, insert, next, parse, plan, read, section, set,
        set_chart,
    };

    const MANIFEST: &str = "[workspace]\n\n[workspace.package]\nversion = \"0.1.0\"\n\
                            edition = \"2024\"\n\n[workspace.dependencies]\n\
                            serde = { version = \"1\" }\n";

    fn version(text: &str) -> Version {
        parse(text).expect("a version")
    }

    #[test]
    fn reads_a_prerelease_and_refuses_what_a_tag_cannot_hold() {
        for text in [
            "1.2.3",
            "0.1.0-rc.1",
            "1.0.0-alpha",
            "1.0.0-0.3.7",
            "1.0.0-x-y.z",
        ] {
            assert_eq!(version(text).to_string(), text);
        }
        // The text of the workflow input becomes a tag, so only the canonical form passes.
        for text in [
            "",
            "1.2",
            "1.2.3.4",
            "v1.2.3",
            "+1.2.3",
            "01.2.3",
            " 1.2.3",
            "1.2.3+build",
            "1.2.3-",
            "1.2.3-rc.",
            "1.2.3-rc..1",
            "1.2.3-rc.01",
            "1.2.3-rc_1",
            "1.2.3-rc.1 ",
            "1.2.3-99999999999999999999",
        ] {
            assert!(parse(text).is_err(), "{text:?}");
        }
    }

    #[test]
    fn orders_prereleases_as_semantic_versioning_does() {
        // The example of the specification, then the neighbours of a candidate.
        let ascending = [
            "1.0.0-alpha",
            "1.0.0-alpha.1",
            "1.0.0-alpha.beta",
            "1.0.0-beta",
            "1.0.0-beta.2",
            "1.0.0-beta.11",
            "1.0.0-rc.1",
            "1.0.0",
            "1.0.1-rc.1",
            "1.1.0",
        ];
        for pair in ascending.windows(2) {
            assert!(
                version(pair[0]) < version(pair[1]),
                "{} < {}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn raises_the_version_of_the_workspace_only() {
        assert_eq!(current(MANIFEST), Ok(version("0.1.0")));
        for (wanted, expected) in [
            ("patch", "0.1.1"),
            ("minor", "0.2.0"),
            ("major", "1.0.0"),
            ("0.1.0", "0.1.0"),
        ] {
            assert_eq!(
                next(&version("0.1.0"), wanted),
                Ok(version(expected)),
                "{wanted}"
            );
        }
        assert!(next(&version("0.2.0"), "0.1.9").is_err());
        assert!(next(&version("0.2.0"), "v1").is_err());

        let raised = set(MANIFEST, &version("0.2.0")).expect("a version line");
        assert_eq!(raised, MANIFEST.replace("\"0.1.0\"", "\"0.2.0\""));
    }

    #[test]
    fn the_chart_takes_the_version_for_itself_and_the_program() {
        let chart = "apiVersion: v2\nversion: 0.1.0\nappVersion: \"0.1.0\"\nname: dqstream\n";
        let raised = set_chart(chart, &version("0.2.0-rc.1")).expect("both lines");
        assert_eq!(
            raised,
            "apiVersion: v2\nversion: 0.2.0-rc.1\nappVersion: \"0.2.0-rc.1\"\nname: dqstream\n"
        );
        assert!(set_chart("version: 0.1.0\n", &version("0.2.0")).is_err());
    }

    /// A release is refused when the chart was not prepared with it, so keep them in step always.
    #[test]
    fn the_chart_of_this_repository_is_at_its_version() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let manifest = read(&root.join("Cargo.toml")).expect("the manifest");
        let chart = read(&root.join(CHART)).expect("the chart");
        let version = current(&manifest).expect("a version");
        assert_eq!(set_chart(&chart, &version).as_ref(), Ok(&chart));
    }

    #[test]
    fn a_candidate_follows_the_version_before_it_and_leads_up_to_its_own() {
        // The manifest holds a version before it is released, so its candidates are not below it.
        for (current, wanted) in [
            ("0.1.0", "0.1.0-rc.1"),
            ("0.1.0", "0.2.0-rc.1"),
            ("0.1.0-rc.1", "0.1.0-rc.2"),
            ("0.1.0-rc.2", "0.1.0"),
        ] {
            assert_eq!(
                next(&version(current), wanted),
                Ok(version(wanted)),
                "{wanted}"
            );
        }
        assert!(next(&version("0.1.0-rc.2"), "0.1.0-rc.1").is_err());
        assert!(next(&version("0.2.0"), "0.1.0-rc.1").is_err());
        // Which version `patch` means after a candidate is not clear, so it is not guessed.
        for keyword in ["patch", "minor", "major"] {
            assert!(next(&version("0.1.0-rc.1"), keyword).is_err(), "{keyword}");
        }

        let candidate = set(MANIFEST, &version("0.1.0-rc.1")).expect("a version line");
        assert_eq!(current(&candidate), Ok(version("0.1.0-rc.1")));
    }

    #[test]
    fn a_prerelease_is_published_under_its_own_tag_only() {
        assert_eq!(image_tags(&version("1.12.3")), ["1.12.3", "1.12"]);
        assert_eq!(image_tags(&version("0.1.0-rc.1")), ["0.1.0-rc.1"]);
        assert_eq!(
            plan(&version("0.1.0")),
            "prerelease=false\ntags=0.1.0 0.1\n"
        );
        assert_eq!(
            plan(&version("0.1.0-rc.1")),
            "prerelease=true\ntags=0.1.0-rc.1\n"
        );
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
        assert_eq!(
            section(&second, &version("0.2.0")),
            Some("No changes for users.")
        );
        assert_eq!(
            section(&second, &version("0.1.0")),
            Some("### Added\n\n- one")
        );
        assert_eq!(section(&second, &version("0.3.0")), None);
        assert!(insert("# Changelog\n", "x").is_err());
    }

    #[test]
    fn a_candidate_has_an_entry_of_its_own() {
        let empty = "# Changelog\n\n<!-- releases -->\n";
        let candidate = insert(empty, &entry("0.1.0-rc.1", "d", &["feat: one"])).expect("a marker");
        assert_eq!(
            section(&candidate, &version("0.1.0-rc.1")),
            Some("### Added\n\n- one")
        );
        assert_eq!(section(&candidate, &version("0.1.0")), None);

        let both = insert(&candidate, &entry("0.1.0", "d", &["fix: two"])).expect("a marker");
        assert_eq!(
            section(&both, &version("0.1.0")),
            Some("### Fixed\n\n- two")
        );
        assert_eq!(
            section(&both, &version("0.1.0-rc.1")),
            Some("### Added\n\n- one")
        );
    }
}
