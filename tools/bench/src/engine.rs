// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The system under test: the `dqstream` binary, watched from outside.

use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
};

use anyhow::{Context, Result, ensure};

/// Clock ticks per second in `/proc/<pid>/stat`.
const TICKS: f64 = 100.0;

/// What the process has used so far.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Usage {
    /// Resident memory in kibibytes: the peak where the system records it, else the current.
    pub memory_kib: u64,
    /// Processor time in seconds, over all cores.
    pub cpu_seconds: f64,
}

/// A running engine; killed when dropped.
#[derive(Debug)]
pub(crate) struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        // Errors mean the process has already exited.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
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
    pub(crate) fn start(
        binary: &Path,
        directory: &Path,
        pipelines: &str,
        cores: Option<usize>,
    ) -> Result<Self> {
        fs::write(directory.join("pipelines.yaml"), pipelines)?;
        let log = fs::File::create(directory.join("engine.log"))?;
        let mut command = match cores {
            Some(cores) => {
                let mut command = Command::new("taskset");
                command
                    .arg("-c")
                    .arg(format!("0-{}", cores.saturating_sub(1)))
                    .arg(binary);
                command
            }
            None => Command::new(binary),
        };
        let child = command
            .current_dir(directory)
            .env("RUST_LOG", "warn")
            .env_remove("DQSTREAM_PIPELINES_PATH")
            .env_remove("DQSTREAM_HEALTH_ADDRESS")
            .stdout(log)
            .stderr(Stdio::null())
            .spawn()
            .context("cannot start the engine")?;
        Ok(Self(child))
    }

    /// Fails if the engine has stopped.
    pub(crate) fn running(&mut self) -> Result<()> {
        let status = self.0.try_wait()?;
        ensure!(status.is_none(), "the engine stopped: {status:?}");
        Ok(())
    }

    /// What the engine has used so far.
    pub(crate) fn usage(&self) -> Result<Usage> {
        let process = Path::new("/proc").join(self.0.id().to_string());
        if process.is_dir() {
            proc_usage(&process)
        } else {
            ps_usage(self.0.id())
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
    let memory_kib = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim_end_matches("kB").trim().parse().ok())
        .context("the engine has stopped")?;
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
        cpu_seconds,
    })
}
