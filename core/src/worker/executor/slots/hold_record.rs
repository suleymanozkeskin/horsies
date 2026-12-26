//! The log record of a held backstop: a debug line when a due backstop of a
//! run starts to wait for the frames that its shared child is writing
//! ([`super::reception_hold`]), and one when the wait ends, with its length.
//! So a slow end tells whether the parent held it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::dispatch::AttemptLog;
use super::seat_runs::Backstop;
use crate::worker::executor::protocol::RunRef;

/// The run whose backstop is held, as the log lines name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeldRun {
    pub(super) run: RunRef,
    pub(super) log: AttemptLog,
    /// The process id of the shared child.
    pub(super) pid: u32,
}

/// Whether the backstop of a run is held now.
#[derive(Debug)]
pub(super) enum HoldRecord {
    NotHeld,
    Held(OpenHold),
}

impl HoldRecord {
    /// Follows `backstop`, the backstop that `held` has from now on. Effects: one
    /// debug line when its hold starts, and one when it ends.
    pub(super) fn follow(&mut self, backstop: Backstop, held: HeldRun) {
        let is_recorded = matches!(self, Self::Held(_));
        match (is_recorded, backstop.is_held()) {
            (false, true) => *self = Self::Held(OpenHold::start(held)),
            (true, false) => *self = Self::NotHeld,
            (false, false) | (true, true) => {}
        }
    }
}

/// A hold that did not end yet. Its drop is its end: the backstop moved on, the
/// run ended, or the child was killed.
#[derive(Debug)]
pub(super) struct OpenHold {
    held: HeldRun,
    since: Instant,
}

impl OpenHold {
    fn start(held: HeldRun) -> Self {
        let HeldRun { run, log, pid } = held;
        tracing::debug!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid,
            "the due backstop of a task waits for the frames that its shared child is writing",
        );
        Self {
            held,
            since: Instant::now(),
        }
    }
}

impl Drop for OpenHold {
    fn drop(&mut self) {
        let HeldRun { run, log, pid } = self.held;
        tracing::debug!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid,
            held_ms = self.since.elapsed().as_millis(),
            "the due backstop of a task waits no longer for the frames of its shared child",
        );
    }
}
