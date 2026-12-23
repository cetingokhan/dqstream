// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! `dqstream profile`: looks at a sample of a stream and proposes a pipeline for it.
//!
//! It runs once and is not on the record path, so it may allocate for each record. What it keeps is
//! bounded: at most [`MAX_FIELDS`] fields, and [`MAX_NUMBERS`] numbers of each.
//!
//! The kinds of the checks it proposes belong to providers. One that is not compiled in is left
//! out, and the proposal is built like any pipeline file before it is written, so a provider that
//! refuses its settings is noticed here and not by the user.

use std::{
    collections::HashMap,
    fmt::Write as _,
    fs::{self, File},
    io::Write as _,
    path::{Path, PathBuf},
    time::Duration,
};

use dqstream_sdk::{Error, Flow, Record, RecordHandler, Source};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::config::SourceConfig;

/// Most fields that are looked at; what comes later is counted and left out.
const MAX_FIELDS: usize = 100;

/// Most numbers kept of a field, from which the bins of its baseline are made.
const MAX_NUMBERS: usize = 10_000;

/// Longest path of a field, in bytes. A longer one is a sign that keys are data.
const MAX_PATH_BYTES: usize = 200;

/// Objects inside each other that are looked into.
const MAX_DEPTH: usize = 16;

/// Fewest numbers a baseline is made from: with fewer, the share of a bin is mostly chance.
const MIN_NUMBERS: u64 = 500;

/// Bins of a baseline, unless equal numbers make fewer.
const BINS: usize = 10;

/// Records asked for in one poll.
const BATCH: usize = 1_000;

/// How long the first record may take: a Kafka consumer has to join its group before it reads.
const FIRST_RECORD: Duration = Duration::from_mins(1);

/// How long nothing may arrive after that before the stream counts as read.
const QUIET: Duration = Duration::from_secs(5);

/// How long the read lasts at most from the first record on, so that it also ends on a slow stream
/// that never pauses.
const LONGEST: Duration = Duration::from_mins(1);

/// How long to wait after a read that failed and may work later.
const RETRY: Duration = Duration::from_millis(500);

/// What `dqstream profile` is asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Options {
    /// The file with the settings of the source.
    pub source: PathBuf,
    /// Most records to read.
    pub records: u64,
    /// The folder for what is written.
    pub output: PathBuf,
}

/// What is known of one field.
#[derive(Debug, Default)]
struct Field {
    /// Records that have a value there, which is not null.
    present: u64,
    /// Those of them whose value is a text.
    texts: u64,
    /// Those of them whose value is `true` or `false`.
    booleans: u64,
    /// Those of them whose value is an object or a list.
    composites: u64,
    /// Those of them whose value is a number.
    numbers: u64,
    /// Whether a number was written with a fraction or an exponent.
    fractions: bool,
    /// The sum of the steps up from one number to the next.
    climbed: f64,
    /// The sum of the steps down.
    fallen: f64,
    /// The last number.
    last: Option<f64>,
    /// A random sample of the numbers, at most [`MAX_NUMBERS`].
    kept: Vec<f64>,
}

impl Field {
    /// Adds a number, keeping a uniform sample of all of them (algorithm R).
    ///
    /// # Arguments
    ///
    /// * `number` - finite.
    /// * `fraction` - whether JSON wrote it with a fraction or an exponent.
    /// * `random` - a random number.
    fn number(&mut self, number: f64, fraction: bool, random: u64) {
        self.numbers += 1;
        self.fractions |= fraction;
        match self.last.replace(number) {
            Some(last) if number > last => self.climbed += number - last,
            Some(last) if number < last => self.fallen += last - number,
            _ => {}
        }
        if self.kept.len() < MAX_NUMBERS {
            self.kept.push(number);
        } else if let Some(place) = usize::try_from(random % self.numbers)
            .ok()
            .and_then(|at| self.kept.get_mut(at))
        {
            *place = number;
        }
    }

    /// The kinds of values the field had, for the report.
    fn types(&self) -> String {
        let number = if self.fractions { "number" } else { "integer" };
        let found: Vec<&str> = [
            (self.numbers, number),
            (self.texts, "text"),
            (self.booleans, "boolean"),
            (self.composites, "object or list"),
        ]
        .into_iter()
        .filter_map(|(count, name)| (count > 0).then_some(name))
        .collect();
        if found.is_empty() {
            "always null".into()
        } else {
            found.join(", ")
        }
    }

    /// A baseline of the numbers: cut points that split the sample into about equal parts, and
    /// how many of the sample are in each part. `None` if the numbers have no shape to
    /// compare with: too few, all equal, or a counter or time that only grows.
    fn baseline(&self) -> Option<Bins> {
        // What stays in a range comes down as far as it goes up.
        let grows = self.climbed > 1.5 * self.fallen;
        if self.numbers < MIN_NUMBERS || grows {
            return None;
        }
        let mut sorted = self.kept.clone();
        sorted.sort_unstable_by(f64::total_cmp);
        // Whole numbers that never repeat are identifiers, in whatever order they come.
        if !self.fractions && sorted.windows(2).all(|pair| pair[0] < pair[1]) {
            return None;
        }
        let smallest = *sorted.first()?;
        let mut edges: Vec<f64> = (1..BINS)
            .map(|part| sorted[part * sorted.len() / BINS])
            // Nothing would be below it.
            .filter(|edge| *edge > smallest)
            .collect();
        edges.dedup();
        if edges.is_empty() {
            return None;
        }
        let mut counts = vec![0_u64; edges.len() + 1];
        for number in &sorted {
            counts[edges.partition_point(|edge| edge <= number)] += 1;
        }
        Some(Bins {
            kind: "numeric",
            edges,
            counts,
        })
    }
}

/// The distribution of a field as a baseline file has it, see `docs/contracts.md`.
#[derive(Debug, Serialize, PartialEq)]
struct Bins {
    /// Always `numeric`.
    #[serde(rename = "type")]
    kind: &'static str,
    /// The cut points, increasing.
    edges: Vec<f64>,
    /// How many numbers each part has; one more than `edges`.
    counts: Vec<u64>,
}

/// What a sample of a stream shows.
#[derive(Debug)]
struct Sample {
    /// Records seen.
    records: u64,
    /// Those of them that are not JSON.
    unreadable: u64,
    /// The fields in the order they were first seen, each with its path without the `$.`.
    fields: Vec<(String, Field)>,
    /// Where each path is in `fields`.
    places: HashMap<String, usize>,
    /// Whether there was a field that is not in `fields`, for lack of room or because no rule
    /// can name it.
    left_out: bool,
    /// The state of the random numbers. They start the same every time, so that the same
    /// records give the same proposal.
    random: u64,
}

impl Default for Sample {
    fn default() -> Self {
        Self {
            records: 0,
            unreadable: 0,
            fields: Vec::new(),
            places: HashMap::new(),
            left_out: false,
            random: 0x9E37_79B9_7F4A_7C15,
        }
    }
}

impl Sample {
    /// The next random number (xorshift64).
    fn random(&mut self) -> u64 {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random
    }

    /// Looks at what is under a path: a value, or the fields of an object.
    ///
    /// # Arguments
    ///
    /// * `path` - the keys so far, joined by dots; empty for the record itself.
    /// * `value` - what is there.
    /// * `depth` - how many objects it is in.
    fn look(&mut self, path: &str, value: &Value, depth: usize) {
        if let Value::Object(fields) = value
            && depth < MAX_DEPTH
        {
            for (key, value) in fields {
                // What a `json_root` rule cannot name.
                if key.is_empty() || key.contains(['.', '[']) {
                    self.left_out = true;
                } else if path.is_empty() {
                    self.look(key, value, depth + 1);
                } else {
                    self.look(&format!("{path}.{key}"), value, depth + 1);
                }
            }
            // An object is a value only where the field has a plain one in other records.
            if !self.places.contains_key(path) {
                return;
            }
        }
        // A record that is a plain value or a list has no fields.
        if path.is_empty() {
            return;
        }
        let random = self.random();
        let Some(field) = self.field(path) else {
            return;
        };
        if !value.is_null() {
            field.present += 1;
        }
        match value {
            Value::Null => {}
            Value::Bool(_) => field.booleans += 1,
            Value::String(_) => field.texts += 1,
            Value::Array(_) | Value::Object(_) => field.composites += 1,
            Value::Number(number) => {
                if let Some(finite) = number.as_f64().filter(|number| number.is_finite()) {
                    field.number(finite, number.is_f64(), random);
                }
            }
        }
    }

    /// The field at a path, added if there is room.
    ///
    /// # Arguments
    ///
    /// * `path` - its keys, joined by dots.
    fn field(&mut self, path: &str) -> Option<&mut Field> {
        let at = match self.places.get(path) {
            Some(at) => *at,
            None if self.fields.len() < MAX_FIELDS && path.len() <= MAX_PATH_BYTES => {
                self.places.insert(path.to_string(), self.fields.len());
                self.fields.push((path.to_string(), Field::default()));
                self.fields.len() - 1
            }
            None => {
                self.left_out = true;
                return None;
            }
        };
        self.fields.get_mut(at).map(|(_, field)| field)
    }

    /// Records that were read as JSON.
    fn readable(&self) -> u64 {
        self.records - self.unreadable
    }
}

impl RecordHandler for Sample {
    fn record(&mut self, record: Record<'_>) -> Flow {
        self.records += 1;
        // As in the pipeline: the id of a schema in front of the JSON is skipped.
        let text = match record.payload {
            Some([0, _, _, _, _, text @ ..]) => text,
            other => other.unwrap_or_default(),
        };
        match serde_json::from_slice(text) {
            Ok(value) => self.look("", &value, 0),
            Err(_) => self.unreadable += 1,
        }
        Flow::Continue
    }
}

/// Reads a sample. Nothing is committed, so whoever reads with the same settings later starts
/// where this did.
///
/// # Arguments
///
/// * `source` - where the records come from.
/// * `records` - most records to read.
///
/// # Errors
///
/// Returns the error of the source if it cannot be read, and [`Error::Permanent`] if there is no
/// record, or none that is JSON with fields.
async fn sample(source: &mut dyn Source, records: u64) -> Result<Sample, Error> {
    let mut sample = Sample::default();
    let mut deadline = Instant::now() + FIRST_RECORD;
    let mut end = None;
    let mut problem = None;
    while sample.records < records {
        let left = usize::try_from(records - sample.records).unwrap_or(BATCH);
        match source.poll(left.min(BATCH), &mut sample).await {
            Ok(0) => {}
            Ok(_) => {
                problem = None;
                let end = *end.get_or_insert_with(|| Instant::now() + LONGEST);
                deadline = end.min(Instant::now() + QUIET);
            }
            Err(Error::Transient(e)) => {
                problem = Some(Error::Transient(e));
                tokio::time::sleep(RETRY).await;
            }
            Err(e) => return Err(e),
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    match problem {
        Some(problem) if sample.records == 0 => Err(problem),
        _ if sample.records == 0 => Err(Error::Permanent(format!(
            "no record arrived from '{}'",
            source.stream()
        ))),
        _ if sample.fields.is_empty() => Err(Error::Permanent(format!(
            "none of the {} records from '{}' is a JSON object with fields",
            sample.records,
            source.stream()
        ))),
        _ => Ok(sample),
    }
}

/// A threshold that a share seen in the sample stays below, with room for chance: half as much
/// again and one percent, rounded up to a thousandth. 1 or more means that nothing would be left
/// to check.
///
/// # Arguments
///
/// * `count` - how many of the records.
/// * `of` - how many there were.
#[expect(
    clippy::cast_precision_loss,
    reason = "a share of a sample needs no more digits"
)]
fn tolerance(count: u64, of: u64) -> f64 {
    let share = count as f64 / of.max(1) as f64;
    (share.mul_add(1.5, 0.01) * 1000.0).ceil() / 1000.0
}

/// What is proposed for a stream.
#[derive(Debug)]
struct Proposal {
    /// The text of the pipeline file.
    pipelines: String,
    /// The text of the baseline file, if a field gets one.
    baseline: Option<String>,
    /// What to tell the user about the sample.
    report: String,
}

/// Writes a text as a YAML scalar that is read as the same text.
///
/// # Arguments
///
/// * `text` - any text.
fn quoted(text: &str) -> String {
    // Every JSON string is a YAML string.
    Value::from(text).to_string()
}

/// Proposes checks for what a sample shows.
///
/// # Arguments
///
/// * `sample` - what was seen.
/// * `stream` - name of the stream, which becomes that of the pipeline.
/// * `source` - its settings, repeated as they were written.
/// * `baseline` - where the baseline file will be.
/// * `offers` - whether a check or output is compiled in, by what it is and its kind.
///
/// # Errors
///
/// Returns [`Error::Config`] if the settings of the source cannot be written as YAML.
fn propose(
    sample: &Sample,
    stream: &str,
    source: &SourceConfig,
    baseline: &Path,
    offers: impl Fn(&str, &str) -> bool,
) -> Result<Proposal, Error> {
    let readable = sample.readable();
    let mut targets = String::new();
    let mut distributions = serde_json::Map::new();
    let mut report = format!(
        "{} records read from '{stream}', {} of them not valid JSON\n",
        sample.records, sample.unreadable
    );
    let allowed = tolerance(sample.unreadable, sample.records);
    if offers("record check", "unreadable_ratio") && allowed < 1.0 {
        let _ = write!(
            targets,
            "      - record: readable\n        checks:\n          - kind: unreadable_ratio\n            \
             config: {{ max_unreadable_ratio: {allowed} }}\n"
        );
    }
    for (path, field) in &sample.fields {
        // Duplicate keys can make a field look more frequent than the records.
        let absent = readable.saturating_sub(field.present);
        let mut checks = String::new();
        let mut proposed = Vec::new();
        let allowed = tolerance(absent, readable);
        if offers("check", "null_ratio") && allowed < 1.0 {
            proposed.push("null_ratio");
            let _ = write!(
                checks,
                "          - kind: null_ratio\n            config: {{ max_null_ratio: {allowed} }}\n"
            );
        }
        if offers("check", "psi_drift")
            && let Some(bins) = field.baseline()
        {
            proposed.push("psi_drift");
            let _ = write!(
                checks,
                "          - kind: psi_drift\n            config:\n              baseline: {}\n              \
                 baseline_field: {}\n              max_psi: 0.25\n              min_samples: {MIN_NUMBERS}\n",
                quoted(&baseline.display().to_string()),
                quoted(path)
            );
            distributions.insert(path.clone(), json!(bins));
        }
        let _ = writeln!(
            report,
            "  {path}: {}, missing or null in {absent}; {}",
            field.types(),
            if proposed.is_empty() {
                "no check".into()
            } else {
                proposed.join(", ")
            }
        );
        if !checks.is_empty() {
            let _ = write!(
                targets,
                "      - field: {}\n        extract: {{ mode: json_root, rule: {} }}\n        checks:\n{checks}",
                quoted(path),
                quoted(&format!("$.{path}"))
            );
        }
    }
    if sample.left_out {
        let _ = writeln!(
            report,
            "  Some fields were left out: a profile has at most {MAX_FIELDS}, and a key that is \
             empty or has '.' or '[' in it cannot be named by a rule"
        );
    }
    let settings = oneyaml::to_string(source)
        .map_err(|e| Error::Config(format!("the source cannot be written as YAML: {e}")))?;
    let settings = settings.trim_end().replace('\n', "\n      ");
    let pipelines = format!(
        "# Proposed by `dqstream profile` from {} records. The thresholds follow what those\n\
         # records had: read them, and change what you know better.\n\
         version: 1\n\
         pipelines:\n  - name: {}\n    source:\n      {settings}\n    \
         sinks: [{{ kind: file, path: results.ndjson }}]\n    \
         processing: {{ window_size: 1000, window_duration: 5m, idle_timeout: 1m }}\n    \
         targets:\n{targets}",
        sample.records,
        quoted(stream),
    );
    let baseline = (!distributions.is_empty()).then(|| {
        let file = json!({
            "schema_version": 1,
            "kind": "dqstream.baseline",
            "description": format!("Made by dqstream profile from {} records", sample.records),
            "fields": distributions,
        });
        format!("{file:#}\n")
    });
    Ok(Proposal {
        pipelines,
        baseline,
        report,
    })
}

/// Writes a file that does not exist yet.
///
/// # Arguments
///
/// * `path` - where.
/// * `text` - what it holds.
///
/// # Errors
///
/// Returns [`Error::Permanent`] if there is such a file already or it cannot be written.
fn write_new(path: &Path, text: &str) -> Result<(), Error> {
    File::create_new(path)
        .and_then(|mut file| file.write_all(text.as_bytes()))
        .map_err(|e| Error::Permanent(format!("cannot write '{}': {e}", path.display())))
}

/// Samples a stream, writes a proposed pipeline and its baseline, and returns what to tell the
/// user.
///
/// # Arguments
///
/// * `options` - what the command line asks for.
/// * `config` - the settings of the source, as they were written.
/// * `source` - the source built from them.
/// * `offers` - whether a check or output is compiled in, by what it is and its kind.
/// * `check` - builds the pipelines of a file's text without starting them.
///
/// # Errors
///
/// Returns an [`Error`] if a file exists already, the stream cannot be sampled, or `check` refuses
/// the proposal, which then is not written.
pub(crate) async fn run(
    options: &Options,
    config: &SourceConfig,
    source: &mut dyn Source,
    offers: impl Fn(&str, &str) -> bool,
    check: impl Fn(&str) -> Result<(), Error>,
) -> Result<String, Error> {
    let pipelines_path = options.output.join("pipelines.yaml");
    let baseline_path = options.output.join("baseline.json");
    // Said before a long read, not after it.
    for path in [&pipelines_path, &baseline_path] {
        if path.exists() {
            return Err(Error::Permanent(format!(
                "'{}' exists already; name another folder with --output",
                path.display()
            )));
        }
    }
    let sample = sample(source, options.records).await?;
    let proposal = propose(&sample, source.stream(), config, &baseline_path, offers)?;

    fs::create_dir_all(&options.output).map_err(|e| {
        Error::Permanent(format!("cannot create '{}': {e}", options.output.display()))
    })?;
    let mut written = String::new();
    // Before the check, which reads it.
    if let Some(baseline) = &proposal.baseline {
        write_new(&baseline_path, baseline)?;
        let _ = writeln!(written, "Baseline: {}", baseline_path.display());
    }
    check(&proposal.pipelines)
        .map_err(|e| Error::Permanent(format!("the proposed pipeline is refused: {e}")))?;
    write_new(&pipelines_path, &proposal.pipelines)?;
    let _ = write!(written, "Pipeline: {}", pipelines_path.display());
    Ok(format!("{}{written}", proposal.report))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use dqstream_sdk::BoxFuture;

    use super::*;

    /// Hands over texts, then nothing.
    struct Texts(VecDeque<Result<String, Error>>);

    impl Source for Texts {
        fn stream(&self) -> &'static str {
            "orders"
        }

        fn poll<'a>(
            &'a mut self,
            max: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                let mut taken = 0;
                while taken < max {
                    match self.0.pop_front() {
                        Some(Ok(text)) => {
                            let record = Record::new(0, 0, Some(text.as_bytes()));
                            assert_eq!(handler.record(record), Flow::Continue);
                            taken += 1;
                        }
                        Some(Err(e)) => return Err(e),
                        None => break,
                    }
                }
                if taken == 0 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(taken)
            })
        }

        fn commit<'a>(
            &'a mut self,
            _positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            panic!("a profile commits nothing")
        }
    }

    /// Has one more record every second.
    struct Drip;

    impl Source for Drip {
        fn stream(&self) -> &'static str {
            "drip"
        }

        fn poll<'a>(
            &'a mut self,
            _max: usize,
            handler: &'a mut dyn RecordHandler,
        ) -> BoxFuture<'a, Result<usize, Error>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let record = Record::new(0, 0, Some(br#"{"a":1}"#));
                assert_eq!(handler.record(record), Flow::Continue);
                Ok(1)
            })
        }

        fn commit<'a>(
            &'a mut self,
            _positions: &'a [(u32, u128)],
        ) -> BoxFuture<'a, Result<(), Error>> {
            panic!("a profile commits nothing")
        }
    }

    fn texts(texts: impl IntoIterator<Item = String>) -> Texts {
        Texts(texts.into_iter().map(Ok).collect())
    }

    fn source_config() -> SourceConfig {
        oneyaml::from_str("{ kind: file, path: \"${INPUT}\" }").expect("valid")
    }

    async fn proposal(records: impl IntoIterator<Item = String>) -> Proposal {
        let sample = sample(&mut texts(records), u64::MAX)
            .await
            .expect("records");
        propose(
            &sample,
            "orders",
            &source_config(),
            Path::new("profile/baseline.json"),
            |_, _| true,
        )
        .expect("a proposal")
    }

    #[tokio::test(start_paused = true)]
    async fn proposes_checks_for_what_the_records_have() {
        let records = (0..1000).map(|n| {
            let region = if n % 10 == 0 { "null" } else { "\"EU\"" };
            format!(
                r#"{{"id":{n},"region":{region},"items":[1],"payload":{{"amount":{}.5,"a.b":1}}}}"#,
                (n * 7) % 100
            )
        });
        let proposal = proposal(records.chain(["{".to_string()])).await;

        let file: Value = oneyaml::from_str(&proposal.pipelines).expect("YAML");
        let pipeline = &file["pipelines"][0];
        assert_eq!(pipeline["name"], "orders");
        assert_eq!(
            pipeline["source"],
            json!({ "kind": "file", "path": "${INPUT}" })
        );
        let targets: Vec<_> = pipeline["targets"]
            .as_array()
            .expect("targets")
            .iter()
            .collect();
        assert_eq!(targets.len(), 5);
        assert_eq!(
            targets[0]["checks"][0]["config"]["max_unreadable_ratio"],
            0.012
        );
        let named = |name: &str| {
            targets
                .iter()
                .find(|target| target["field"] == name)
                .expect("a target")
        };
        // 10 % is seen, so 16 % is allowed.
        assert_eq!(
            named("region")["checks"][0]["config"]["max_null_ratio"],
            0.16
        );
        // A counter has no shape to compare with.
        assert_eq!(named("id")["checks"].as_array().map(Vec::len), Some(1));
        let amount = named("payload.amount");
        assert_eq!(amount["extract"]["rule"], "$.payload.amount");
        assert_eq!(
            amount["checks"][1]["config"]["baseline_field"],
            "payload.amount"
        );

        let baseline: Value = serde_json::from_str(&proposal.baseline.expect("one")).expect("JSON");
        let fields = baseline["fields"].as_object().expect("fields");
        assert_eq!(fields.len(), 1);
        let amount = &fields["payload.amount"];
        assert_eq!(amount["edges"][0], 10.5);
        assert_eq!(amount["counts"], json!(vec![100; BINS]));
        assert!(proposal.report.contains("Some fields were left out"));
    }

    #[test]
    fn keeps_no_more_than_its_bounds() {
        let mut sample = Sample::default();
        let wide: serde_json::Map<_, _> = (0..300).map(|n| (format!("f{n}"), json!(1))).collect();
        sample.look("", &Value::Object(wide), 0);
        assert_eq!(sample.fields.len(), MAX_FIELDS);
        assert!(sample.left_out);
        for n in 0..3 * MAX_NUMBERS {
            sample.look("", &json!({ "f0": n % 1000 }), 0);
        }
        let field = &sample.fields[0].1;
        assert_eq!(field.kept.len(), MAX_NUMBERS);
        assert_eq!(
            field.kept.capacity(),
            field.kept.capacity().min(2 * MAX_NUMBERS)
        );
        // The sample is drawn from all of them, so its middle is that of the numbers.
        let bins = field.baseline().expect("a shape");
        assert!((bins.edges[4] - 500.0).abs() < 50.0, "{:?}", bins.edges);
    }

    #[test]
    fn looks_no_deeper_than_its_bound() {
        let mut deep = json!(1);
        for _ in 0..100 {
            deep = json!({ "a": deep });
        }
        let mut sample = Sample::default();
        sample.look("", &deep, 0);
        assert_eq!(sample.fields.len(), 1);
        assert_eq!(sample.fields[0].1.composites, 1);
    }

    #[test]
    fn makes_a_baseline_only_of_numbers_with_a_shape() {
        let field = |numbers: &mut dyn Iterator<Item = f64>, fraction| {
            let mut field = Field::default();
            for number in numbers {
                field.number(number, fraction, 0);
            }
            field.baseline()
        };
        // Two values make two bins, neither of them empty.
        let two = field(&mut (0..1000).map(|n| f64::from(n % 4 / 3)), false).expect("a shape");
        assert_eq!((two.edges, two.counts), (vec![1.0], vec![750, 250]));
        assert_eq!(field(&mut (0..1000).map(|_| 5.0), false), None);
        assert_eq!(
            field(&mut (0..1000).map(|n| f64::from(n) / 2.0), true),
            None
        );
        assert_eq!(
            field(&mut (0..1000).map(|n| f64::from(n * 7 % 1009)), false),
            None
        );
        assert_eq!(field(&mut (0..499).map(|n| f64::from(n % 7)), false), None);
    }

    #[test]
    fn allows_a_little_more_than_was_seen() {
        for (count, of, allowed) in [(0, 10, 0.01), (1, 100, 0.025), (10, 10, 1.51)] {
            assert!(
                (tolerance(count, of) - allowed).abs() < 1e-9,
                "{count} of {of}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ends_after_enough_records_or_when_no_more_arrive() {
        let record = || r#"{"a":1}"#.to_string();
        let mut source = texts((0..5000).map(|_| record()));
        assert_eq!(sample(&mut source, 1500).await.expect("read").records, 1500);
        assert_eq!(source.0.len(), 3500);

        // One each second, without a pause.
        let mut source = Drip;
        let read = sample(&mut source, 1500).await.expect("read").records;
        assert!((59..=61).contains(&read), "{read}");

        let mut source = texts([record()]);
        // One that may work later does not end the read.
        source.0.push_front(Err(Error::Transient("away".into())));
        assert_eq!(sample(&mut source, 1500).await.expect("read").records, 1);

        for (records, expected) in [
            (vec![], "no record arrived"),
            (vec!["[1]"], "none of the 1"),
        ] {
            let mut source = texts(records.into_iter().map(String::from));
            let error = sample(&mut source, 10)
                .await
                .expect_err("nothing")
                .to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn leaves_out_checks_that_are_not_compiled_in() {
        let numbers = (0..1000).map(|n| format!(r#"{{"a":{}}}"#, n * 7 % 100));
        let sample = sample(&mut texts(numbers), 1000).await.expect("records");
        let only = |what: &str, kind: &str| (what, kind) == ("check", "null_ratio");
        let proposal = propose(&sample, "s", &source_config(), Path::new("b"), only).expect("one");
        assert!(proposal.baseline.is_none());
        assert_eq!(
            proposal.pipelines.matches("kind:").count(),
            3,
            "{}",
            proposal.pipelines
        );
    }
}
