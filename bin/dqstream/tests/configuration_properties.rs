// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Properties of reading a pipeline file, checked with the harness of the `configuration` fuzz
//! target on damaged versions of its seeds.

use std::{fs, path::Path};

use proptest::{collection::vec, prelude::*, sample::select};

#[path = "../../../fuzz/harness/configuration.rs"]
mod harness;

/// What a damaged line can be given in place of what it had.
const AWKWARD: [&str; 30] = [
    "",
    "0",
    "-1",
    "18446744073709551616",
    "1e400",
    ".nan",
    ".inf",
    "null",
    "[]",
    "{}",
    "[1, 2]",
    "{ a: b }",
    "true",
    "\"\"",
    "\"\\u001f\"",
    "${",
    "${UNSET}",
    "$${",
    "*broker",
    "&loop [*loop]",
    "!tag x",
    "<<: *broker",
    "plugin: x",
    "999999999999h",
    "amount >",
    "((((amount))))",
    "amount in [1, 'a']",
    "record: order",
    "connection_ref: brokers",
    "brokers",
];

/// The seeds of the fuzz target and the pipeline file of the repository, with their names. They
/// are bytes, as an input that a fuzzer found need not be text.
fn seeds() -> Vec<(String, Vec<u8>)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut seeds: Vec<(String, Vec<u8>)> = fs::read_dir(root.join("fuzz/seeds/configuration"))
        .expect("the seeds")
        .map(|entry| {
            let path = entry.expect("a folder entry").path();
            let name = path.file_name().expect("a file").to_string_lossy();
            (name.into_owned(), fs::read(&path).expect("a seed"))
        })
        .collect();
    let shipped = fs::read(root.join("pipelines.yaml")).expect("the pipeline file");
    seeds.push(("valid-pipelines.yaml".into(), shipped));
    seeds.sort();
    seeds
}

/// One change of one line of a file.
#[derive(Debug, Clone)]
enum Damage {
    /// The line is left out.
    Remove,
    /// The line appears twice.
    Repeat,
    /// What follows the last `: ` of the line, or the whole line, becomes this.
    Replace(&'static str),
    /// The line is indented by this many more spaces.
    Indent(usize),
}

/// Applies each change to the line it names.
fn damaged(text: &str, changes: &[(prop::sample::Index, Damage)]) -> String {
    let mut lines: Vec<String> = text.lines().map(String::from).collect();
    for (at, damage) in changes {
        if lines.is_empty() {
            break;
        }
        let at = at.index(lines.len());
        match damage {
            Damage::Remove => {
                lines.remove(at);
            }
            Damage::Repeat => lines.insert(at, lines[at].clone()),
            Damage::Replace(with) => {
                let keep = lines[at].rfind(": ").map_or(0, |colon| colon + 2);
                lines[at].truncate(keep);
                lines[at].push_str(with);
            }
            Damage::Indent(spaces) => lines[at].insert_str(0, &" ".repeat(*spaces)),
        }
    }
    lines.join("\n")
}

fn damage() -> impl Strategy<Value = Damage> {
    prop_oneof![
        Just(Damage::Remove),
        Just(Damage::Repeat),
        select(&AWKWARD[..]).prop_map(Damage::Replace),
        (1_usize..5).prop_map(Damage::Indent),
    ]
}

#[test]
fn the_seeds_are_accepted_or_refused_as_their_names_say() {
    for (name, content) in seeds() {
        assert_eq!(harness::run(&content), name.starts_with("valid-"), "{name}");
    }
}

proptest! {
    #[test]
    fn takes_a_damaged_pipeline_file(
        seed in any::<prop::sample::Index>(),
        changes in vec((any::<prop::sample::Index>(), damage()), 1..5),
    ) {
        let seeds = seeds();
        let text = String::from_utf8_lossy(&seeds[seed.index(seeds.len())].1);
        let content = damaged(&text, &changes);
        harness::run(content.as_bytes());
    }

    #[test]
    fn takes_any_text(content in any::<String>()) {
        harness::run(content.as_bytes());
    }
}
