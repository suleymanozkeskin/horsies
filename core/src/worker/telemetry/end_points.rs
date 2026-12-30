//! The points of the end of an attempt: the end reached the worker, and its
//! write returned.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::attempt_ended`], a task that reached no child | `perennial.task.claims.released` |
//! | [`WorkerTelemetry::attempt_ended`], a run | `perennial.task.attempts`, `perennial.task.attempts.end_not_known`, `perennial.task.run.duration` |
//! | [`WorkerTelemetry::attempt_recorded`] | `perennial.task.record.duration`, `perennial.task.retries` |
//! | [`WorkerTelemetry::end_retried`] | `perennial.end_path.retries` |
//! | [`WorkerTelemetry::held_ends_changed`] | `perennial.end_path.held_ends`, `perennial.end_path.held_bytes` |
//! | [`WorkerTelemetry::held_end_refused`] | `perennial.end_path.held_ends.refused` |
//! | [`WorkerTelemetry::end_write_span_ended`] | `perennial.end_path.span_ended` |
//!
//! A run that the stop request of an operator or of a workflow stopped
//! counts with the outcome `CANCELLED` and no error code. A run that the
//! worker stopped because its claim was lost counts no attempt: this worker
//! records no outcome for it, and recovery or the later claim does.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::{TelemetryOn, WorkerTelemetry};
use crate::worker::executor::slots::outcome::ReadEnd;
use crate::worker::executor::slots::{
    ChildPlacement, ClaimedTask, NotRunCause, Placed, Settlement, TerminalState, WrittenEnd,
};
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode, PROCESS_LOSS_CODES};
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::types::status::TaskAttemptOutcome;
use perennial_core_telemetry::telemetry::declared::{ErrorCodeValue, NoCauseCode};
use perennial_core_telemetry::telemetry::labels::{ClaimReleaseReason, ResendCause};

/// What the end point noted for the record point of the same attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndNoted {
    /// The record point records nothing: telemetry is off, the task reached
    /// no child, or this worker records no outcome for it.
    NothingToRecord,
    /// The end reached the worker at `seen`. A retry that the write of the
    /// end schedules counts under `error_code`, the label of the code that
    /// ended the attempt.
    Seen {
        seen: Instant,
        error_code: ErrorCodeValue,
    },
}

/// The release reason of a task that reached no child. Pure.
pub(crate) fn release_reason_of(cause: NotRunCause) -> ClaimReleaseReason {
    match cause {
        NotRunCause::PoolStopping => ClaimReleaseReason::PoolStopping,
        NotRunCause::PoolFailed => ClaimReleaseReason::PoolFailed,
        NotRunCause::QueueFull => ClaimReleaseReason::QueueFull,
        NotRunCause::NoChildOfItsKind => ClaimReleaseReason::NoChildOfItsKind,
        NotRunCause::RunnerBeatsFailedClosed => ClaimReleaseReason::RunnerBeatsFailedClosed,
    }
}

/// The outcome of a failed end: `CANCELLED` for a stop at a stop request,
/// `WORKER_FAILURE` when the code is one of the process loss codes (the
/// attempt did not cause the loss), else `FAILED`. Pure.
pub(crate) fn failed_outcome_of(seat_end: SeatEndCode, error_code: &str) -> TaskAttemptOutcome {
    let stopped = seat_end == SeatEndCode::StoppedAtStopRequest;
    let process_loss = BuiltInCode::from_str_code(error_code)
        .is_some_and(|code| PROCESS_LOSS_CODES.contains(&code));
    match (stopped, process_loss) {
        (true, _) => TaskAttemptOutcome::Cancelled,
        (false, true) => TaskAttemptOutcome::WorkerFailure,
        (false, false) => TaskAttemptOutcome::Failed,
    }
}

impl WorkerTelemetry {
    /// The end `end` of `task` reached the worker. A task that reached no
    /// child counts a released claim; a run counts its attempt and its run
    /// time from `placement`. Returns what the record point of the same
    /// attempt needs.
    pub(crate) fn attempt_ended(
        &self,
        task: &ClaimedTask,
        placement: &ChildPlacement,
        end: &ReadEnd,
    ) -> EndNoted {
        match self {
            Self::Off => EndNoted::NothingToRecord,
            Self::On(on) => on.ended(task, placement, end),
        }
    }

    /// Writes the end `read` of `task` with `write`, between the end point
    /// and the record point of the attempt: the end that reached the worker
    /// is noted before the write, and the settlement of the write is
    /// recorded after it. Gives what `write` gave.
    pub(crate) async fn around_end_write<W, Fut>(
        &self,
        task: &ClaimedTask,
        placement: &ChildPlacement,
        read: ReadEnd,
        write: W,
    ) -> Settlement
    where
        W: FnOnce(ReadEnd) -> Fut,
        Fut: std::future::Future<Output = Settlement>,
    {
        let noted = self.attempt_ended(task, placement, &read);
        let settled = write(read).await;
        self.attempt_recorded(task, noted, settled);
        settled
    }

    /// The write of the end of `task` returned `settled`: the record time
    /// and a scheduled retry, after an end that `noted` saw.
    pub(crate) fn attempt_recorded(
        &self,
        task: &ClaimedTask,
        noted: EndNoted,
        settled: Settlement,
    ) {
        match (self, noted) {
            (Self::Off, _) | (_, EndNoted::NothingToRecord) => {}
            (Self::On(on), EndNoted::Seen { seen, error_code }) => {
                on.recorded(task, seen, error_code, settled);
            }
        }
    }

    /// An end write is sent again, for `cause`.
    pub(crate) fn end_retried(&self, cause: ResendCause) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.end_path_retries.add((cause,), 1);
            }
        }
    }

    /// The worker now holds `count` ends, with `held` bytes of results.
    pub(crate) fn held_ends_changed(&self, count: usize, held: ByteSize) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                // A gauge holds an `f64`: exact up to 2^53, above every sum of
                // held results and every seat count.
                let _count = on.metrics.end_path_held_ends.set((), count as f64);
                let _bytes = on
                    .metrics
                    .end_path_held_bytes
                    .set((), held.size_bytes() as f64);
            }
        }
    }

    /// The held end store did not keep an end for a resend: its byte bound was
    /// reached.
    pub(crate) fn held_end_refused(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.end_path_held_ends_refused.add((), 1);
            }
        }
    }

    /// The end-write span of an end ended before a send applied.
    pub(crate) fn end_write_span_ended(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.end_path_span_ended.add((), 1);
            }
        }
    }
}

impl TelemetryOn {
    /// The `error_code` label of the code `code`.
    fn code_value(&self, code: &str) -> ErrorCodeValue {
        self.registry.labels().error_codes.value_of_code(code)
    }

    fn ended(&self, task: &ClaimedTask, placement: &ChildPlacement, end: &ReadEnd) -> EndNoted {
        let seen = Instant::now();
        match (end, placement) {
            (ReadEnd::NotDispatched(cause), _) => {
                let _recorded = self
                    .metrics
                    .claims_released
                    .add((release_reason_of(*cause),), 1);
                EndNoted::NothingToRecord
            }
            (ReadEnd::ClaimLost | ReadEnd::ReleasedAtDrain, _) => EndNoted::NothingToRecord,
            (ReadEnd::EndUnknown, _) => {
                let _recorded = self.metrics.end_not_known.add(
                    (
                        self.task_label(&task.task_name),
                        self.queue_label(&task.queue_name),
                        task.execution,
                    ),
                    1,
                );
                EndNoted::NothingToRecord
            }
            (ran, ChildPlacement::Placed(placed)) => self.ran(task, placed, ran, seen),
            (_, ChildPlacement::NotPlaced) => {
                // A child sent this end, so it took the task: the placement
                // of a task is told before its end.
                let log = task.log();
                tracing::error!(
                    task_run_id = %task.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    "the end of task {} came from a child with no placement; its end is not \
                     recorded",
                    task.task_id,
                );
                EndNoted::NothingToRecord
            }
        }
    }

    /// The outcome and the code label of a run that ended with `end`.
    fn outcome_of(&self, end: &ReadEnd) -> (TaskAttemptOutcome, ErrorCodeValue) {
        match end {
            ReadEnd::Completed { .. } => {
                (TaskAttemptOutcome::Completed, ErrorCodeValue::NO_ERROR_CODE)
            }
            ReadEnd::Failed {
                seat_end,
                error_code,
                ..
            } => {
                let outcome = failed_outcome_of(*seat_end, error_code);
                let code = match outcome {
                    TaskAttemptOutcome::Cancelled => ErrorCodeValue::NO_ERROR_CODE,
                    TaskAttemptOutcome::Completed
                    | TaskAttemptOutcome::Failed
                    | TaskAttemptOutcome::WorkerFailure => self.code_value(error_code),
                };
                (outcome, code)
            }
            ReadEnd::Cancelled => (TaskAttemptOutcome::Cancelled, ErrorCodeValue::NO_ERROR_CODE),
            ReadEnd::NotDispatched(_)
            | ReadEnd::EndUnknown
            | ReadEnd::ClaimLost
            | ReadEnd::ReleasedAtDrain => {
                unreachable!("an end that ran carries an outcome: {end:?}")
            }
        }
    }

    fn ran(&self, task: &ClaimedTask, placed: &Placed, end: &ReadEnd, seen: Instant) -> EndNoted {
        let (outcome, error_code) = self.outcome_of(end);
        let task_label = self.task_label(&task.task_name);
        let _counted = self
            .metrics
            .attempts
            .add((task_label, task.execution, outcome, error_code), 1);
        let _timed = self.metrics.run_duration.observe(
            (task_label, task.execution, outcome),
            seen.saturating_duration_since(placed.at),
        );
        EndNoted::Seen { seen, error_code }
    }

    fn recorded(
        &self,
        task: &ClaimedTask,
        seen: Instant,
        error_code: ErrorCodeValue,
        settled: Settlement,
    ) {
        match settled {
            Settlement::Written(written) => {
                self.record_time(task, seen);
                match written {
                    WrittenEnd::RetryScheduled { .. } => self.count_retry(task, error_code),
                    WrittenEnd::Terminal(TerminalState::Completed)
                    | WrittenEnd::Terminal(TerminalState::Failed)
                    | WrittenEnd::ClaimReleased => {}
                }
            }
            Settlement::NotHeld | Settlement::RecordedByCancel => self.record_time(task, seen),
            Settlement::LeftToRecovery
            | Settlement::EndWriteSpanEnded(_)
            | Settlement::EndBatcherClosed(_)
            | Settlement::HeldEndsAtBound
            | Settlement::WriteFailed => {}
        }
    }

    /// One retry, under the code that ended the attempt. A retry has a
    /// cause: an end with no code that schedules a retry is a defect of the
    /// end path. It is logged, and the retry counts under `undeclared`, never
    /// under the empty text.
    fn count_retry(&self, task: &ClaimedTask, error_code: ErrorCodeValue) {
        let cause = match error_code.as_cause() {
            Ok(cause) => cause,
            Err(NoCauseCode) => {
                let log = task.log();
                tracing::error!(
                    task_run_id = %task.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    "the retry of task {} has no error code; it counts under undeclared",
                    task.task_id,
                );
                match self.registry.labels().error_codes.undeclared().as_cause() {
                    Ok(undeclared) => undeclared,
                    Err(NoCauseCode) => unreachable!("undeclared is a code"),
                }
            }
        };
        let _retried = self.metrics.retries.add(
            (
                self.task_label(&task.task_name),
                self.queue_label(&task.queue_name),
                cause,
            ),
            1,
        );
    }

    /// One record time: from the end that the worker saw to now.
    fn record_time(&self, task: &ClaimedTask, seen: Instant) {
        let _timed = self
            .metrics
            .record_duration
            .observe((task.execution,), seen.elapsed());
    }
}
