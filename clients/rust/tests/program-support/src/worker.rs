//! A live worker process of a program test.
//!
//! The process starts in a process group of its own, with its output in a file. A stop sends `SIGTERM`, which makes the
//! worker drain its children, and kills the whole group when the process does not exit within [`STOP_WAIT`]. Dropping
//! the value kills the group.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use perennial::Client;

use crate::error::SupportError;

/// The longest wait for the exit after `SIGTERM`.
pub const STOP_WAIT: Duration = Duration::from_secs(60);
/// The longest wait for the exit after `SIGKILL`.
pub const KILL_WAIT: Duration = Duration::from_secs(10);
/// The longest wait until a worker is visible in the health report.
pub const READY_WAIT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// The last lines of the output that a failure shows.
const LOG_LINES_SHOWN: usize = 40;

static LOG_COUNT: AtomicU32 = AtomicU32::new(0);

#[derive(Debug)]
pub struct WorkerProcess {
    child: Child,
    log_path: PathBuf,
}

fn process_error(subject: &str, cause: impl std::fmt::Display) -> SupportError {
    SupportError::Process {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

/// Sends `signal` to the process group of `pid`. The group exists as long as the process or one of its children runs.
/// A pid that names no single process sends nothing ([`group_of`]).
fn signal_group(pid: u32, signal: libc::c_int) {
    let Some(group) = group_of(pid) else {
        return;
    };
    // SAFETY: `kill` reads its two integer arguments only. The group is positive, so its negative names the group that
    // this value started, and never the group of this process (0) or every process (-1).
    let _sent = unsafe { libc::kill(-group, signal) };
}

/// The process group that the child `pid` leads (it starts with `process_group(0)`): its pid as a positive `pid_t`.
/// `None` for a pid that names no single process: `kill(-0)` would signal the group of this process, and a pid above the
/// largest `pid_t` gives no `pid_t`. Pure.
fn group_of(pid: u32) -> Option<libc::pid_t> {
    match libc::pid_t::try_from(pid) {
        Ok(group) if group > 0 => Some(group),
        Ok(_) | Err(_) => None,
    }
}

impl WorkerProcess {
    /// Starts `binary` with the environment `DATABASE_URL=database_url` and the extra variables `env`.
    pub fn spawn(
        binary: &Path,
        database_url: &str,
        env: &[(&str, &str)],
    ) -> Result<WorkerProcess, SupportError> {
        use std::os::unix::process::CommandExt;

        let count = LOG_COUNT.fetch_add(1, Ordering::SeqCst);
        let log_path = std::env::temp_dir().join(format!(
            "perennial-program-worker-{}-{count}.log",
            std::process::id()
        ));
        let log = File::create(&log_path)
            .map_err(|cause| process_error("create the worker log", cause))?;
        let log_again = log
            .try_clone()
            .map_err(|cause| process_error("clone the worker log", cause))?;
        let mut command = Command::new(binary);
        let _configured = command
            .env("DATABASE_URL", database_url)
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_again))
            .process_group(0);
        let child = command
            .spawn()
            .map_err(|cause| process_error(&format!("start {}", binary.display()), cause))?;
        Ok(WorkerProcess { child, log_path })
    }

    /// The last lines of the output of the process.
    pub fn log_tail(&self) -> String {
        let text = std::fs::read_to_string(&self.log_path).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        let start = lines.len().saturating_sub(LOG_LINES_SHOWN);
        lines[start..].join("\n")
    }

    /// Whether the process has exited: `Some` with its status, `None` while it runs.
    pub fn exited(&mut self) -> Result<Option<ExitStatus>, SupportError> {
        self.child
            .try_wait()
            .map_err(|cause| process_error("poll the worker process", cause))
    }

    fn wait_for_exit(&mut self, bound: Duration) -> Result<Option<ExitStatus>, SupportError> {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.exited()? {
                return Ok(Some(status));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Sends `SIGTERM` and waits for the exit. A process that does not exit within [`STOP_WAIT`] is killed with its
    /// group, and the answer is an error. On a clean exit the log file is removed.
    pub fn stop(mut self) -> Result<ExitStatus, SupportError> {
        if let Some(status) = self.exited()? {
            return Ok(status);
        }
        signal_group_of(&self.child, libc::SIGTERM);
        match self.wait_for_exit(STOP_WAIT)? {
            Some(status) => {
                signal_group_of(&self.child, libc::SIGKILL);
                let _removed = std::fs::remove_file(&self.log_path);
                Ok(status)
            }
            None => {
                signal_group_of(&self.child, libc::SIGKILL);
                let killed = self.wait_for_exit(KILL_WAIT)?;
                Err(SupportError::Process {
                    subject: "stop the worker process".to_owned(),
                    cause: format!(
                        "no exit within {STOP_WAIT:?}; killed ({killed:?}); last output:\n{}",
                        self.log_tail()
                    ),
                })
            }
        }
    }
}

fn signal_group_of(child: &Child, signal: libc::c_int) {
    signal_group(child.id(), signal);
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            signal_group_of(&self.child, libc::SIGKILL);
            let _waited = self.child.wait();
        }
    }
}

/// Waits until the health report of `app` lists at least `count` workers, or `bound` passes. A report that cannot be
/// read yet (the first worker has not made the schema) is polled again.
pub async fn wait_for_workers(
    app: &Client,
    count: usize,
    bound: Duration,
) -> Result<(), SupportError> {
    let deadline = Instant::now() + bound;
    loop {
        if let Ok(report) = app.ops().health().await
            && report.workers.len() >= count
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(SupportError::TimedOut {
                subject: format!("{count} workers in the health report within {bound:?}"),
            });
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Waits until the health report of `app` lists at least one worker, or `bound` passes.
pub async fn wait_for_worker(app: &Client, bound: Duration) -> Result<(), SupportError> {
    wait_for_workers(app, 1, bound).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_positive_pid_t_names_a_group() {
        assert_eq!(group_of(4242), Some(4242));
        assert_eq!(group_of(i32::MAX as u32), Some(i32::MAX));
        for pid in [0, i32::MAX as u32 + 1, u32::MAX] {
            assert_eq!(group_of(pid), None, "{pid}");
        }
    }
}
