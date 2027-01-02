// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The system under test, `dqstream` or an adapter of another tool, watched from outside.

use std::{
    cell::Cell,
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};

use crate::tool::Limits;

/// Clock ticks per second in `/proc/<pid>/stat`.
const TICKS: f64 = 100.0;
/// The control group a limited tool runs in. The entry point of the comparison container
/// (`tools/compare/limits.sh`) prepares the tree above it.
const GROUP: &str = "/sys/fs/cgroup/tool";
/// How often the memory of a limited tool is read: finding the shared pages of a large process
/// takes the kernel a few milliseconds.
const MEMORY_EVERY: Duration = Duration::from_millis(500);
/// Where a measured engine serves its metrics. Fixed, so that the driver knows it without
/// reading the log; only one engine runs at a time.
const METRICS_ADDRESS: &str = "127.0.0.1:9464";
/// How often the metrics are scraped.
const SCRAPE_EVERY: Duration = Duration::from_secs(1);
/// How long one scrape may take, which is how long the engine allows.
const SCRAPE_PATIENCE: Duration = Duration::from_secs(5);
/// How long the engine has to answer its first scrape.
const FIRST_SCRAPE: Duration = Duration::from_secs(10);

/// Whether the measured engine serves metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Metrics {
    /// No address is set, as in a default installation.
    #[default]
    Off,
    /// The address is set and nothing scrapes it.
    On,
    /// The address is set and scraped once a second.
    Scraped,
}

impl Metrics {
    /// The mode with this name on the command line.
    ///
    /// # Arguments
    ///
    /// * `name` - `off`, `on` or `scraped`.
    pub(crate) fn parse(name: &str) -> Option<Self> {
        match name {
            "off" => Some(Self::Off),
            "on" => Some(Self::On),
            "scraped" => Some(Self::Scraped),
            _ => None,
        }
    }

    /// The name on the command line and in the report.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
            Self::Scraped => "scraped",
        }
    }
}

/// Scrapes the metrics of the engine from a thread of its own until it is dropped.
#[derive(Debug)]
struct Scraper {
    /// Set when the engine is dropped.
    stop: Arc<AtomicBool>,
    /// What the scrapes gave so far.
    seen: Arc<Scrapes>,
    /// When the scraping began.
    since: Instant,
}

/// What the scrapes of one engine gave.
#[derive(Debug, Default)]
struct Scrapes {
    /// Scrapes that were answered with all the text.
    answered: AtomicU64,
    /// Scrapes that were not, after the first one that was.
    failed: AtomicU64,
    /// Bytes of the last answer.
    bytes: AtomicU64,
}

impl Scraper {
    /// Starts scraping.
    fn start() -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(Scrapes::default());
        let (stopped, scrapes) = (Arc::clone(&stop), Arc::clone(&seen));
        thread::spawn(move || {
            // From one start to the next, so that the time a scrape takes does not add up.
            let mut due = Instant::now();
            while !stopped.load(Ordering::Relaxed) {
                match scrape() {
                    Some(bytes) => {
                        scrapes.answered.fetch_add(1, Ordering::Relaxed);
                        scrapes.bytes.store(bytes, Ordering::Relaxed);
                    }
                    // Before the first answer the engine may not listen yet.
                    None if scrapes.answered.load(Ordering::Relaxed) > 0
                        && !stopped.load(Ordering::Relaxed) =>
                    {
                        scrapes.failed.fetch_add(1, Ordering::Relaxed);
                    }
                    None => {}
                }
                due += SCRAPE_EVERY;
                thread::sleep(due.saturating_duration_since(Instant::now()));
            }
        });
        Self {
            stop,
            seen,
            since: Instant::now(),
        }
    }
}

impl Drop for Scraper {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        println!(
            "  metrics: {} scrapes answered, the last with {} bytes",
            self.seen.answered.load(Ordering::Relaxed),
            self.seen.bytes.load(Ordering::Relaxed)
        );
    }
}

/// Asks the engine for its metrics once and reads all of the answer: its length in bytes, or
/// `None` if it did not answer with them.
fn scrape() -> Option<u64> {
    let address: SocketAddr = METRICS_ADDRESS.parse().ok()?;
    let mut stream = TcpStream::connect_timeout(&address, SCRAPE_PATIENCE).ok()?;
    stream.set_read_timeout(Some(SCRAPE_PATIENCE)).ok()?;
    stream.set_write_timeout(Some(SCRAPE_PATIENCE)).ok()?;
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: bench\r\n\r\n")
        .ok()?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).ok()?;
    answer
        .starts_with(b"HTTP/1.1 200")
        .then_some(answer.len() as u64)
}

/// What the process has used so far.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Usage {
    /// Resident memory in kibibytes: the peak where the system records it, else the current. For
    /// a limited tool, the current memory of all its processes, with shared pages counted once.
    pub memory_kib: u64,
    /// The most memory the control group of a limited tool was charged with, in kibibytes: also
    /// counts files the kernel keeps in memory for it.
    pub charged_kib: Option<u64>,
    /// Processor time in seconds, over all cores.
    pub cpu_seconds: f64,
}

/// A running engine; killed when dropped.
#[derive(Debug)]
pub(crate) struct Engine {
    /// The process that was started; it may have started more.
    child: Child,
    /// The control group of a limited tool.
    group: Option<Group>,
    /// What scrapes its metrics, if anything does.
    scraper: Option<Scraper>,
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Errors mean the process has already exited.
        if let Some(group) = &self.group {
            let _ = fs::write(group.path.join("cgroup.kill"), "1");
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(group) = &self.group {
            // The group can be removed once the kernel is done with its last process.
            for _ in 0..100 {
                if fs::remove_dir(&group.path).is_ok() {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// A control group that holds one tool with all its processes to its limits.
#[derive(Debug)]
struct Group {
    /// Its folder.
    path: PathBuf,
    /// When the memory was last read, and what it was in kibibytes.
    memory: Cell<Option<(Instant, u64)>>,
}

impl Group {
    /// Makes an empty group with these limits.
    ///
    /// # Arguments
    ///
    /// * `limits` - processors and memory.
    fn new(limits: Limits) -> Result<Self> {
        let path = PathBuf::from(GROUP);
        // The root of a machine has no such file. A group made there would escape the limits of
        // the container, and be seen by the whole machine.
        ensure!(
            path.with_file_name("cgroup.type").is_file(),
            "the control groups here are those of the machine, not of a container"
        );
        fs::create_dir(&path).with_context(|| {
            format!("cannot make {GROUP}: limits need the container of ./dqdev compare")
        })?;
        let set = |file: &str, value: String| {
            fs::write(path.join(file), value).with_context(|| format!("cannot set {file}"))
        };
        set(
            "cpuset.cpus",
            format!("0-{}", limits.cores.saturating_sub(1)),
        )?;
        set("memory.max", (limits.memory_mib << 20).to_string())?;
        set("memory.swap.max", "0".to_string())?;
        Ok(Self {
            path,
            memory: Cell::new(None),
        })
    }

    /// A number from one of the group's files, by the name it has there.
    ///
    /// # Arguments
    ///
    /// * `file` - name of the file.
    /// * `name` - the word before the number; empty if the file is just the number.
    fn number(&self, file: &str, name: &str) -> Result<u64> {
        let text = fs::read_to_string(self.path.join(file))?;
        text.lines()
            .find_map(|line| {
                let (key, value) = line.rsplit_once(' ').unwrap_or(("", line));
                (key == name).then(|| value.parse().ok())?
            })
            .with_context(|| format!("no {name} in {file}"))
    }

    /// What all processes of the group have used so far.
    fn usage(&self) -> Result<Usage> {
        let memory_kib = match self.memory.get() {
            Some((read, kib)) if read.elapsed() < MEMORY_EVERY => kib,
            _ => {
                let processes = fs::read_to_string(self.path.join("cgroup.procs"))?;
                // A process may end between the two reads.
                let kib = processes
                    .lines()
                    .filter_map(|process| {
                        fs::read_to_string(format!("/proc/{process}/smaps_rollup")).ok()
                    })
                    .filter_map(|text| kibibytes(&text, "Pss:"))
                    .sum();
                self.memory.set(Some((Instant::now(), kib)));
                kib
            }
        };
        Ok(Usage {
            memory_kib,
            charged_kib: Some(self.number("memory.peak", "")? >> 10),
            #[expect(clippy::cast_precision_loss, reason = "microseconds of one run")]
            cpu_seconds: self.number("cpu.stat", "usage_usec")? as f64 / 1e6,
        })
    }
}

/// The amount in a line such as `VmHWM:   123 kB`.
///
/// # Arguments
///
/// * `text` - of a file under `/proc`.
/// * `name` - what the line starts with, colon included.
fn kibibytes(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(name))
        .and_then(|value| value.trim_end_matches("kB").trim().parse().ok())
}

impl Engine {
    /// Starts `binary` in `directory` with the given pipeline file.
    ///
    /// # Arguments
    ///
    /// * `binary` - the `dqstream` program.
    /// * `directory` - gets the pipeline file and the log.
    /// * `pipelines` - content of the pipeline file.
    /// * `cores` - hold the process to this many processor cores (Linux, with `taskset`).
    /// * `limits` - run it in a control group with these limits instead.
    /// * `processes` - how many of them share the work, as members of one consumer group.
    /// * `metrics` - whether it serves metrics, and whether they are scraped.
    pub(crate) fn start(
        binary: &Path,
        directory: &Path,
        pipelines: &str,
        cores: Option<usize>,
        limits: Option<Limits>,
        processes: usize,
        metrics: Metrics,
    ) -> Result<Self> {
        fs::write(directory.join("pipelines.yaml"), pipelines)?;
        let mut command = match cores {
            Some(cores) if limits.is_none() => {
                let mut command = Command::new("taskset");
                command
                    .arg("-c")
                    .arg(format!("0-{}", cores.saturating_sub(1)))
                    .arg(binary);
                command
            }
            _ if processes > 1 => {
                // One that stops ends the shell, and so the run.
                let mut command = Command::new("sh");
                command
                    .arg("-c")
                    .arg(
                        r#"i=0; while [ $i -lt "$1" ]; do { "$0"; kill $$; } & i=$((i + 1)); done; wait"#,
                    )
                    .arg(binary)
                    .arg(processes.to_string());
                command
            }
            _ => Command::new(binary),
        };
        command
            .env("RUST_LOG", "warn")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .env_remove("DQSTREAM_HEALTH_ADDRESS")
            .env_remove("DQSTREAM_METRICS_ADDRESS")
            .stderr(Stdio::null());
        if metrics != Metrics::Off {
            command.env("DQSTREAM_METRICS_ADDRESS", METRICS_ADDRESS);
        }
        let mut engine = Self::spawn(command, directory, limits)?;
        if metrics == Metrics::Scraped {
            engine.scraper = Some(Scraper::start());
        }
        Ok(engine)
    }

    /// Starts the adapter of another tool.
    ///
    /// # Arguments
    ///
    /// * `adapter` - its program.
    /// * `directory` - gets the file with its work, the log and what the tool writes.
    /// * `work` - what it has to do.
    /// * `limits` - what the tool may use.
    pub(crate) fn adapter(
        adapter: &Path,
        directory: &Path,
        work: &serde_json::Value,
        limits: Limits,
    ) -> Result<Self> {
        let file = directory.join("work.json");
        fs::write(&file, work.to_string())?;
        let mut command = Command::new(adapter);
        command.arg(file);
        Self::spawn(command, directory, Some(limits))
    }

    /// Starts a prepared command, in a control group if it is limited.
    ///
    /// # Arguments
    ///
    /// * `command` - what to run.
    /// * `directory` - where it runs; gets the log.
    /// * `limits` - what it and all it starts may use; `None` for no control group.
    fn spawn(command: Command, directory: &Path, limits: Option<Limits>) -> Result<Self> {
        let log = fs::File::create(directory.join("engine.log"))?;
        let group = limits.map(Group::new).transpose()?;
        let mut command = command;
        if let Some(group) = &group {
            // The shell enters the group and then becomes the tool, so that nothing the tool
            // does is left out.
            let mut inside = Command::new("sh");
            inside
                .args(["-c", r#"echo $$ > "$0" && exec "$@""#])
                .arg(group.path.join("cgroup.procs"))
                .arg(command.get_program())
                .args(command.get_args());
            for (name, value) in command.get_envs() {
                match value {
                    Some(value) => inside.env(name, value),
                    None => inside.env_remove(name),
                };
            }
            // Other tools say on the error stream why they stopped.
            inside.stderr(fs::File::create(directory.join("adapter.err"))?);
            command = inside;
        }
        let child = command
            .current_dir(directory)
            .stdout(log)
            .spawn()
            .context("cannot start the engine")?;
        Ok(Self {
            child,
            group,
            scraper: None,
        })
    }

    /// Fails if the engine has stopped.
    pub(crate) fn running(&mut self) -> Result<()> {
        let status = self.child.try_wait()?;
        let killed = self
            .group
            .as_ref()
            .map_or(Ok(0), |group| group.number("memory.events", "oom_kill"))?;
        ensure!(killed == 0, "the engine needed more memory than its limit");
        ensure!(status.is_none(), "the engine stopped: {status:?}");
        if let Some(scraper) = &self.scraper {
            // A run that is meant to be scraped and is not would be measured as something else.
            let late = scraper.since.elapsed() > FIRST_SCRAPE;
            let answered = scraper.seen.answered.load(Ordering::Relaxed);
            ensure!(
                answered > 0 || !late,
                "the engine does not answer on {METRICS_ADDRESS}"
            );
            let failed = scraper.seen.failed.load(Ordering::Relaxed);
            ensure!(failed == 0, "{failed} scrapes of {METRICS_ADDRESS} failed");
        }
        Ok(())
    }

    /// What the engine has used so far.
    pub(crate) fn usage(&self) -> Result<Usage> {
        if let Some(group) = &self.group {
            return group.usage();
        }
        let process = Path::new("/proc").join(self.child.id().to_string());
        if process.is_dir() {
            proc_usage(&process)
        } else {
            ps_usage(self.child.id())
        }
    }
}

/// Usage as Linux records it.
///
/// # Arguments
///
/// * `process` - the process's folder under `/proc`.
fn proc_usage(process: &Path) -> Result<Usage> {
    let status = fs::read_to_string(process.join("status"))?;
    let memory_kib = kibibytes(&status, "VmHWM:").context("the engine has stopped")?;
    let stat = fs::read_to_string(process.join("stat"))?;
    // The name in parentheses may hold spaces; the numbers come after it.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .context("unexpected /proc stat")?
        .1
        .split_whitespace()
        .collect();
    // The 14th and 15th field of the file: time in user and in system mode.
    let ticks = |index: usize| -> Result<f64> {
        Ok(fields.get(index).context("short /proc stat")?.parse()?)
    };
    Ok(Usage {
        memory_kib,
        charged_kib: None,
        cpu_seconds: (ticks(11)? + ticks(12)?) / TICKS,
    })
}

/// Usage as `ps` reports it, for systems without `/proc`.
///
/// # Arguments
///
/// * `process` - process ID.
fn ps_usage(process: u32) -> Result<Usage> {
    let output = Command::new("ps")
        .args(["-o", "rss=,time=", "-p", &process.to_string()])
        .output()?;
    let text = String::from_utf8(output.stdout)?;
    let mut parts = text.split_whitespace();
    let memory_kib = parts.next().context("the engine has stopped")?.parse()?;
    let mut cpu_seconds = 0.0;
    for part in parts.next().context("ps gave no time")?.split(':') {
        cpu_seconds = cpu_seconds * 60.0 + part.parse::<f64>()?;
    }
    Ok(Usage {
        memory_kib,
        charged_kib: None,
        cpu_seconds,
    })
}

#[cfg(test)]
mod tests {
    use super::Metrics;

    #[test]
    fn knows_the_ways_to_measure_metrics_by_name() {
        for metrics in [Metrics::Off, Metrics::On, Metrics::Scraped] {
            assert_eq!(Metrics::parse(metrics.name()), Some(metrics));
        }
        assert_eq!(Metrics::parse("yes"), None);
        assert_eq!(Metrics::default(), Metrics::Off);
    }
}
