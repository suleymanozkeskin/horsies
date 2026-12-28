//! The two ends of a worker process of the TypeScript client.
//!
//! - The worker stopped, on a signal or a drain request. `app.serve()`
//!   returns, and the process ends as the program of its runtime ends. The
//!   command `perennial worker` gives a cleanup of the module its time
//!   (`perennial/src/engine/process_end.ts`). The last log records reach the
//!   log at the end of the environment ([`super::environment`]).
//! - The worker stopped itself, because its liveness check failed. Another
//!   worker may run its runs already, so a thread of the core ends the
//!   process at once ([`self_stop_exit`]). The log records in the channel go
//!   to stderr, at most [`EXIT_DRAIN_BOUND`], then `_exit`. No cleanup and
//!   no exit hook of the program runs: the JavaScript thread may run code or
//!   be blocked, and the exit hooks of Node and Bun can crash while it runs
//!   code. The process would then end by a signal in place of its code.

use std::sync::Arc;

use perennial_core::process_exit::{ExitDrain, ProcessExit, EXIT_DRAIN_BOUND};

use crate::logging::bridge::running_log;

/// How the core ends the process of a worker that stops itself (the module
/// text has the rule).
pub fn self_stop_exit() -> ProcessExit {
    ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(write_log_to_stderr)))
}

/// Write the log records in the channel to stderr, within
/// [`EXIT_DRAIN_BOUND`]. From now on the forwarder does not wait for the
/// JavaScript thread. Does nothing in a process with no log bridge.
fn write_log_to_stderr() {
    if let Some(log) = running_log() {
        log.sink().switch_to_stderr();
        // The process ends whatever the wait gave.
        let _outcome = log.wait_for_drain(EXIT_DRAIN_BOUND);
    }
}

#[cfg(test)]
mod tests {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::logging::bridge::started_log;
    use crate::logging::levels::RecordLevel;

    /// Set only in the process that
    /// [`the_last_log_record_of_a_worker_that_stops_itself_reaches_stderr`]
    /// starts.
    const PROBE_ENV: &str = "PERENNIAL_TYPESCRIPT_SELF_STOP_PROBE";
    const PROBE_TEST: &str = "process_core::worker_end::tests::self_stop_probe";
    /// The exit code of the probe.
    const PROBE_CODE: i32 = 5;
    /// Records that the forwarder does not write in the time of an exit
    /// that does not wait for it. The channel holds them.
    const RECORDS: usize = 4_000;
    /// How long the first thread of the probe runs code: past its end.
    const PROBE_BUSY: Duration = Duration::from_secs(20);

    fn record_text(number: usize) -> String {
        format!("record {number} of the planned self stop")
    }

    /// The body of the probe process: one thread runs code, as the
    /// JavaScript thread of a worker does, and a second thread logs and ends
    /// the process, as the liveness watch does. Without the variable this
    /// test returns at once.
    #[test]
    fn self_stop_probe() {
        if std::env::var_os(PROBE_ENV).is_none() {
            return;
        }
        let log = started_log().expect("the log of the probe starts");
        let _watch = std::thread::spawn(move || {
            for number in 1..=RECORDS {
                log.push_bridge_record(RecordLevel::Error, record_text(number));
            }
            self_stop_exit().end(PROBE_CODE);
        });
        let until = Instant::now() + PROBE_BUSY;
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        panic!("the self stop did not end the process");
    }

    #[test]
    fn the_last_log_record_of_a_worker_that_stops_itself_reaches_stderr() {
        let this_binary = std::env::current_exe().expect("the path of this test binary");
        let probe = Command::new(this_binary)
            .args(["--exact", PROBE_TEST, "--nocapture"])
            .env(PROBE_ENV, "1")
            .stdin(Stdio::null())
            .output()
            .expect("the probe runs");
        let stderr = String::from_utf8_lossy(&probe.stderr);
        assert_eq!(probe.status.code(), Some(PROBE_CODE), "{:?}", probe.status);
        assert!(
            stderr.contains(&record_text(RECORDS)),
            "the last record is lost; {} lines came",
            stderr.lines().count()
        );
    }
}
