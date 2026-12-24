// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The system under test, `dqstream` or an adapter of another tool, watched from outside.

use std::{
    cell::Cell,
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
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
    pub(crate) fn start(
        binary: &Path,
        directory: &Path,
        pipelines: &str,
        cores: Option<usize>,
        limits: Option<Limits>,
        processes: usize,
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
            .stderr(Stdio::null());
        Self::spawn(command, directory, limits)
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
        Ok(Self { child, group })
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
