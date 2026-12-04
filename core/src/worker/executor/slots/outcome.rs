//! The hand-off from an [`AttemptEnd`] to the existing outcome writers
//! (Python executor design, section 4.7). One end gives one statement, then
//! phase 2 when the statement owes it.
//!
//! | End | Statement |
//! |---|---|
//! | `NotDispatched` | `horsies_release_claims` with placement `SAME_CLASS`; the row goes back to the queue |
//! | `Result`, a value | a plain task: its row in the next batch of the finalize batcher; a workflow task: the workflow success |
//! | `Result`, a task error | the failed attempt, with the retry the policy admits for its code |
//! | `Result` that does not read as the envelope | the failed attempt, `WORKER_SERIALIZATION_ERROR`, no retry |
//! | `StoppedBeforeRunning` | none; an expired workflow task replays phase 2; an unconfirmed start releases its unstarted attempt (`horsies_release_unstarted_attempt`), a held end; a start refused for good charges its attempt `START_REFUSED` with the retry the policy admits (`horsies_charge_refused_start`, from CLAIMED or RUNNING), a held end; the child's stop before start already wrote every other stop, the orphan cancel included |
//! | `WorkerFailure` | the failed attempt, `DATABASE_ERROR`, no retry |
//! | `TimedOut`, `KilledForLoop`, `Crashed` | the failed attempt with `TASK_TIMEOUT`, the loop code or `WORKER_CRASHED`, the retry the policy admits, at the placement of the end, under the claimed-row rule `RELEASE`: a row that is still CLAIMED goes back to the queue in the same statement |
//! | `EndUnknown` | none: stale recovery or the lease decides the row |
//! | `Cancelled` | none: the cancel statement (`horsies_cancel_task`) wrote the `CANCELLED` attempt and moved the row ([`Settlement::RecordedByCancel`]) |
//! | `ClaimLost` | none: the claim was lost while the run held it; the row belongs to recovery or to the later claim ([`Settlement::NotHeld`]) |
//!
//! The durable end path: the writer reads each end once, builds its stored
//! envelope once, and holds the end in the held ends of the worker with the
//! byte length of its stored payload (`crate::worker::end_write_span`). A
//! held end is sent again within its end-write span; an end that is not
//! held gets one send at once and is never dropped before it. Each send has
//! the end-write deadline `min(I, time left in the span)`. A database error
//! never decides between a retry and a failure: an error that may clear
//! sends the write again while the span has time left. After
//! [`TIMEOUT_WRITE_SENDS`] failed sends of a `TASK_TIMEOUT` write, crash
//! recovery writes `TASK_TIMEOUT` at the same placement within the rest of
//! the span (Python `_recover_timed_out_row`). A crash-recovery write sent
//! again stores [`CRASH_RECOVERY_RETRY_PREFIX`] and the message of its first
//! send (Python `_retry_finalize_future`). A plain success sent again joins
//! a later batch; a row whose batch committed before its reply was lost
//! answers `AlreadyApplied`. A span that ends settles as
//! [`Settlement::EndWriteSpanEnded`]; the row waits for stale recovery. The
//! hold of an end drops when phase 1 ends, before phase 2: phase 2 has its
//! own outbox record and recovery.

use std::future::Future;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::value::RawValue;
use uuid::Uuid;

use tokio::time::Instant;

use super::dispatch::{
    AttemptEnd, CancelledEnd, ClaimedTask, LoopKillCode, NotRunCause, Settlement, TerminalState,
    TimeoutCancel, TimeoutSeen, WrittenEnd,
};
use crate::broker::attempt_writes::{
    AttemptFailure, AttemptFailureKind, ClaimHolder, FinishFailedAttempt, RetryPlacement,
    RetryRequest,
};
use crate::broker::claims::{
    release_claims, release_unstarted_attempt, ReleaseBatch, ReleaseClaims, ReleaseOutcome,
    ReleasePlacement, UnstartedRelease,
};
use crate::broker::{BrokerError, PostgresBroker};
use crate::core::config::payload::{enforce_payload_policy, PayloadKind, PayloadPolicy};
use crate::core::config::ByteSize;
use crate::core::history::errors::HistoryLeafRefusal;
use crate::core::lifecycle::{AttemptPlacement, OwnedClaim, TerminalizationOutcome};
use crate::core::task::error::{
    BuiltInTaskCode, OperationalCode, OutcomeCode, TaskError, TaskErrorCode,
};
use crate::core::task::result::{read_task_result_text, TaskResult, TaskResultText};
use crate::db::Transience;
use crate::events::{AttemptStart, LostClaimEnd};
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::end_write_span::{
    send_within_span, EndHold, EndHolding, EndSend, FailedSends, SendAgain, StageOutcome,
    StageSends, StageStart, WaitEnd,
};
use crate::worker::execution::{
    end_write_deadline, persist_failed_attempt, persist_refused_start, persist_undecodable_result,
    persist_unreported_attempt, persist_workflow_success, phase_retry_delay, run_phase2,
    FinalizeError, FinalizeOutcome, FinalizeStage, Phase2Work, PhaseTwoForm,
    UnreportedAttemptWrite, WriteFailure,
};
use crate::worker::executor::protocol::{
    FailureDetail, ProcessId, ResultEnvelopeText, StopReason, TaskOrigin, TaskTimeoutMs,
};
use crate::worker::finalize_batch::statement::WorkerPoolSuccessWrite;
use crate::worker::finalize_batch::{
    BatchWriteError, FinalizeBatcher, PlainSuccess, RowAnswer, RowBatching, RowNotWritten,
    SuccessBatchWrite,
};
use crate::worker::recovery::early_coverage::EarlyCoverageWake;
use crate::worker::retry::{admit_retry, RetryAdmission};
use crate::worker::unstarted_reclaim::{reclaim_delay, ReclaimWakes};
use crate::workflow_engine::child_spec::ChildSpecSource;

/// The text of a worker failure with no detail (Python
/// `_WORKER_FAILURE_FALLBACK`).
const WORKER_FAILURE_FALLBACK: &str = "Worker failure";

/// The message of the attempt of a start refused for good. The child logged
/// the error of the start statement, with the task id.
const START_REFUSED_MESSAGE: &str = "The database refused the start of the attempt with an error \
     that no resend clears, or its answer did not decode; no task code ran. The worker child \
     logged the error.";

/// Sends of a `TASK_TIMEOUT` write, the first included, before its
/// crash-recovery form takes over within the rest of the end-write span
/// (Python `_FINALIZE_TIMEOUT_MAX_RETRIES` retries after the first send).
pub const TIMEOUT_WRITE_SENDS: NonZeroU32 = match NonZeroU32::new(4) {
    Some(sends) => sends,
    None => panic!("4 is not zero"),
};
/// The start of the message of a crash-recovery write that is sent again
/// after a database error; the message of the first send follows. The
/// text is the one of `_retry_finalize_future` in
/// `core/worker/finalize.py` of the `v0.7.0` package.
pub const CRASH_RECOVERY_RETRY_PREFIX: &str = "Retry after future-stage finalize error: ";
/// Sends of the release of a claim that no child took, the first included.
pub const RELEASE_SENDS: u32 = 3;
/// The bytes that the held ends charge for the release of an unstarted
/// attempt: the release stores no payload.
const UNSTARTED_RELEASE_STORED_BYTES: ByteSize = ByteSize::from_bytes(0);

/// The stage of an outcome write, for the log lines and the `stage` label of
/// `horsies.finalize.retries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStage {
    /// The write of an end the child reported (Python `PHASE1`).
    PhaseOne,
    /// The `TASK_TIMEOUT` write of an attempt that reached its deadline
    /// (Python `TIMEOUT`).
    TimeoutWrite,
    /// The write of a child the worker killed or lost, and the last step of
    /// a `TASK_TIMEOUT` write whose retries all failed (Python `FUTURE`).
    CrashRecovery,
    /// The release of an unstarted attempt: a child that stopped with
    /// `OWNERSHIP_UNCONFIRMED` ran no task code
    /// (`horsies_release_unstarted_attempt`).
    UnstartedRelease,
}

impl WriteStage {
    /// The stage name of the log lines: the value of Python's
    /// `FinalizeStage` for this stage.
    pub(crate) fn log_name(self) -> &'static str {
        match self {
            Self::PhaseOne => "phase1_persist",
            Self::TimeoutWrite => "timeout_write",
            Self::CrashRecovery => "future",
            Self::UnstartedRelease => "unstarted_release",
        }
    }
}

/// What one write of phase 1 did.
enum PhaseOneOutcome {
    /// The write applied or was refused; what it owes follows.
    Finalize(FinalizeOutcome),
    /// The row was still CLAIMED by this claim generation: the statement put
    /// it back in the queue with no attempt row.
    ClaimReleased,
}

/// One write of phase 1, sent again on a retryable database error. Each send
/// borrows it, so no send builds or copies its payload: a success holds its
/// stored envelope, built once at the read (a send clones the pointer); a
/// failure holds its command, built once before the first send.
enum PhaseOneWrite {
    Success { envelope: Arc<str> },
    Undecodable { diagnosis: String },
    Failure(FinishFailedAttempt),
}

impl PhaseOneWrite {
    /// The state that this write sets when it applies as a terminal write.
    fn terminal_state(&self) -> TerminalState {
        match self {
            Self::Success { .. } => TerminalState::Completed,
            Self::Undecodable { .. } | Self::Failure(_) => TerminalState::Failed,
        }
    }
}

/// The write of a reported result as the read left it. A task error is kept
/// as read: it becomes its failed attempt once, at the write, when the
/// placement of the attempt is known ([`ReadWrite::into_phase_one`]).
enum ReadWrite {
    Success {
        envelope: Arc<str>,
    },
    Undecodable {
        diagnosis: String,
    },
    TaskError {
        error: TaskError,
        envelope: ResultEnvelopeText,
    },
}

impl ReadWrite {
    /// The bytes that the held ends charge for this write: the byte length
    /// of the payload it stores (the envelope of a success or of a task
    /// error, the diagnosis of an envelope that does not read). Pure.
    fn stored_bytes(&self) -> ByteSize {
        let length = match self {
            Self::Success { envelope } => envelope.len(),
            Self::Undecodable { diagnosis } => diagnosis.len(),
            Self::TaskError { envelope, .. } => envelope.byte_len(),
        };
        byte_size_of(length)
    }

    /// The write that every send of this end borrows. The envelope of a task
    /// error moves into its failed attempt ([`task_error_write`]), with
    /// `placement`: the end keeps one copy. Pure.
    fn into_phase_one(
        self,
        task: &ClaimedTask,
        worker_id: &str,
        placement: AttemptPlacement,
    ) -> PhaseOneWrite {
        match self {
            Self::Success { envelope } => PhaseOneWrite::Success { envelope },
            Self::Undecodable { diagnosis } => PhaseOneWrite::Undecodable { diagnosis },
            Self::TaskError { error, envelope } => PhaseOneWrite::Failure(task_error_write(
                task, worker_id, &error, envelope, placement,
            )),
        }
    }
}

/// `length` bytes. Pure.
fn byte_size_of(length: usize) -> ByteSize {
    ByteSize::from_bytes(u64::try_from(length).unwrap_or(u64::MAX))
}

/// How an end that the writer writes is held while its write is sent: an
/// [`EndHold`] built at the read. Dropping it ends the hold.
#[derive(Debug)]
pub struct WriteHold(EndHold);

impl WriteHold {
    /// The hold, for the tests of the read.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> &EndHold {
        &self.0
    }
}

/// How the result envelope that a child reported reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultRead {
    /// The task returned a value.
    Value,
    /// The task returned an error with this code.
    TaskError(TaskErrorCode),
    /// The envelope does not read: the attempt fails with
    /// `WORKER_SERIALIZATION_ERROR`, never retried.
    Unreadable,
}

/// A result that a child reported, read once: how it reads, the write that
/// records it, and how the end is held while the write is sent.
pub struct ReadResult {
    read: ResultRead,
    write: ReadWrite,
    hold: WriteHold,
}

impl ReadResult {
    /// The hold of the end, for the tests of the read.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> &EndHold {
        self.hold.hold()
    }

    /// The stored envelope of a success, for the tests of the read.
    #[cfg(test)]
    pub(crate) fn success_envelope(&self) -> Option<&Arc<str>> {
        match &self.write {
            ReadWrite::Success { envelope } => Some(envelope),
            ReadWrite::Undecodable { .. } | ReadWrite::TaskError { .. } => None,
        }
    }

    /// The text of the reported envelope of a task error, for the tests of
    /// the read.
    #[cfg(test)]
    pub(crate) fn task_error_envelope(&self) -> Option<&ResultEnvelopeText> {
        match &self.write {
            ReadWrite::TaskError { envelope, .. } => Some(envelope),
            ReadWrite::Success { .. } | ReadWrite::Undecodable { .. } => None,
        }
    }

    /// The failed attempt that every send of a task error borrows, as the
    /// write builds it ([`ReadWrite::into_phase_one`]), for the tests of the
    /// one envelope.
    #[cfg(test)]
    pub(crate) fn task_error_command(
        self,
        task: &ClaimedTask,
        worker_id: &str,
        placement: AttemptPlacement,
    ) -> Option<FinishFailedAttempt> {
        match self.write.into_phase_one(task, worker_id, placement) {
            PhaseOneWrite::Failure(command) => Some(command),
            PhaseOneWrite::Success { .. } | PhaseOneWrite::Undecodable { .. } => None,
        }
    }
}

/// One attempt end whose result envelope, when the child reported one, is
/// read once ([`OutcomeWriter::read_end`]). Each variant is the end of
/// [`AttemptEnd`] of the same name; `start` is the start that the child
/// reported, for the lifecycle points (the writer does not read it). Each
/// end that the writer writes carries its hold, taken at the read.
pub enum ReadEnd {
    NotDispatched(NotRunCause),
    Result {
        result: Box<ReadResult>,
        start: AttemptStart,
    },
    StoppedBeforeRunning(StopReason),
    /// The child stopped before RUNNING with `OwnershipUnconfirmed`: it ran
    /// no task code, and its start may have committed. The release of the
    /// unstarted attempt is an end of the attempt, held from the read.
    /// [`ReadEnd::view`] shows it as the stop it is.
    StartNotConfirmed {
        hold: WriteHold,
    },
    /// The child stopped before RUNNING with `StartRefused`: it ran no task
    /// code, and the start was refused for good. The charge of the attempt
    /// is an end of the attempt, held from the read. [`ReadEnd::view`]
    /// shows it as the stop it is.
    StartRefused {
        hold: WriteHold,
    },
    WorkerFailure {
        detail: FailureDetail,
        start: AttemptStart,
        hold: WriteHold,
    },
    TimedOut {
        timeout: TaskTimeoutMs,
        retry: RetryPlacement,
        cancel: TimeoutCancel,
        seen: TimeoutSeen,
        hold: WriteHold,
    },
    KilledForLoop {
        code: LoopKillCode,
        retry: RetryPlacement,
        reason: FailureDetail,
        hold: WriteHold,
    },
    Crashed {
        reason: FailureDetail,
        hold: WriteHold,
    },
    EndUnknown {
        pid: ProcessId,
    },
    Cancelled(CancelledEnd),
    ClaimLost(LostClaimEnd),
}

/// What the lifecycle points read of an attempt end: the end, with a
/// reported result as it reads. Holds no payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndView<'a> {
    /// The task never reached a child.
    NotDispatched(NotRunCause),
    /// The child reported a result envelope, and the start `start`.
    Result {
        read: &'a ResultRead,
        start: AttemptStart,
    },
    /// The child stopped before it set the row RUNNING.
    StoppedBeforeRunning(StopReason),
    /// The worker code of the child failed; the child reported the start
    /// `start`.
    WorkerFailure { start: AttemptStart },
    /// The deadline decided: the child reported it with its start, or the
    /// worker killed the child (`seen`).
    TimedOut { seen: TimeoutSeen },
    /// A blocked event loop ended the run.
    KilledForLoop(LoopKillCode),
    /// The child was lost with its exit seen.
    Crashed,
    /// The child was killed and its exit was not seen.
    EndUnknown { pid: ProcessId },
    /// An operator cancelled the task while it ran.
    Cancelled(CancelledEnd),
    /// The claim was lost while the run held it, and the worker stopped the
    /// run.
    ClaimLost(LostClaimEnd),
}

impl ReadEnd {
    /// What the lifecycle points read of this end.
    pub fn view(&self) -> EndView<'_> {
        match self {
            Self::NotDispatched(cause) => EndView::NotDispatched(*cause),
            Self::Result { result, start } => EndView::Result {
                read: &result.read,
                start: *start,
            },
            Self::StoppedBeforeRunning(reason) => EndView::StoppedBeforeRunning(*reason),
            Self::StartNotConfirmed { .. } => {
                EndView::StoppedBeforeRunning(StopReason::OwnershipUnconfirmed)
            }
            Self::StartRefused { .. } => EndView::StoppedBeforeRunning(StopReason::StartRefused),
            Self::WorkerFailure { start, .. } => EndView::WorkerFailure { start: *start },
            Self::TimedOut { seen, .. } => EndView::TimedOut { seen: *seen },
            Self::KilledForLoop { code, .. } => EndView::KilledForLoop(*code),
            Self::Crashed { .. } => EndView::Crashed,
            Self::EndUnknown { pid } => EndView::EndUnknown { pid: *pid },
            Self::Cancelled(end) => EndView::Cancelled(*end),
            Self::ClaimLost(end) => EndView::ClaimLost(*end),
        }
    }
}

/// The write of attempt ends: the [`OutcomeWriter`] of a worker, or a
/// scripted writer in a test.
pub trait EndWrites: Send + Sync {
    /// An end whose result envelope is read.
    type Read: Send;

    /// Read `end` once: the result envelope of a reported result is parsed
    /// here and nowhere else. Writes nothing.
    fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> Self::Read;

    /// What the lifecycle points read of `read`.
    fn view(read: &Self::Read) -> EndView<'_>;

    /// Write the end that `read` holds, then phase 2 when it is owed. The
    /// attempt row of the end keeps `placement`.
    fn write_end(
        &self,
        task: &ClaimedTask,
        read: Self::Read,
        placement: AttemptPlacement,
    ) -> impl Future<Output = Settlement> + Send;
}

/// What the failed-attempt statement does with a row that is still CLAIMED
/// by this claim generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimedRowRule {
    /// The child reported a result, so the row must be RUNNING; a CLAIMED
    /// row is not held (`horsies_finish_failed_attempt` with `REFUSE`).
    Refuse,
    /// A killed child, which may have died before it set the row RUNNING: a
    /// CLAIMED row goes back to the queue with no attempt, in the same
    /// statement (`RELEASE`).
    Release,
    /// The child reported a start refused for good: a CLAIMED row is charged
    /// as a RUNNING row is, with the identity of the worker that holds the
    /// claim (`horsies_charge_refused_start`, `CHARGE`).
    Charge,
}

/// The retry that the task's policy admits for `code` (Python
/// `retry_request_for`). Pure.
pub fn retry_request(
    task: &ClaimedTask,
    code: Option<&str>,
    placement: RetryPlacement,
) -> RetryRequest {
    match admit_retry(
        task.retry.retry_count,
        task.retry.max_retries,
        task.options.retry(),
        code,
    ) {
        RetryAdmission::Admitted(rule) => RetryRequest::RetryAfter {
            expected_retry_count: task.retry.retry_count,
            delay_seconds: rule.delay_seconds((task.retry.retry_count + 1).unsigned_abs()),
            placement,
        },
        RetryAdmission::RetriesSpent | RetryAdmission::NoPolicy | RetryAdmission::CodeNotListed => {
            RetryRequest::NoRetry
        }
    }
}

fn fence(task: &ClaimedTask, worker_id: &str) -> OwnedClaim {
    OwnedClaim {
        worker_id: worker_id.to_owned(),
        claimed_at: task.claimed_at,
    }
}

/// The error envelope of a failure the worker writes.
fn error_envelope(error: TaskError) -> String {
    serde_json::to_string(&TaskResult::<serde_json::Value>::Err(error))
        .expect("a task error holds only JSON values, so its envelope encodes")
}

/// The failed attempt of a task error the child reported, with the
/// placement of the attempt; the envelope text moves into the command. Pure.
pub fn task_error_write(
    task: &ClaimedTask,
    worker_id: &str,
    error: &TaskError,
    envelope: ResultEnvelopeText,
    attempt_placement: AttemptPlacement,
) -> FinishFailedAttempt {
    let error_code = Some(error.error_code.to_string());
    FinishFailedAttempt {
        task_id: task.task_id,
        fence: fence(task, worker_id),
        retry: retry_request(task, error_code.as_deref(), RetryPlacement::SameClass),
        result_json: envelope.into_string(),
        error_code,
        failed_reason: None,
        attempt: AttemptFailure {
            kind: AttemptFailureKind::Failed,
            error_message: error.message.clone(),
            failed_reason: None,
        },
        placement: attempt_placement,
    }
}

/// The failed attempt of a failure of the child's worker code (Python
/// `_worker_failure_command`): `DATABASE_ERROR`, never retried, with the
/// placement of the attempt. Pure.
pub fn worker_failure_write(
    task: &ClaimedTask,
    worker_id: &str,
    detail: &str,
    attempt_placement: AttemptPlacement,
) -> FinishFailedAttempt {
    let message = match detail.is_empty() {
        true => WORKER_FAILURE_FALLBACK.to_owned(),
        false => detail.to_owned(),
    };
    let mut error = TaskError::built_in(OperationalCode::DatabaseError, message.clone());
    error.data = Some(crate::core::codec::JsonText::of_engine_value(
        &serde_json::json!({ "task_id": task.task_id.to_string() }),
    ));
    FinishFailedAttempt {
        task_id: task.task_id,
        fence: fence(task, worker_id),
        retry: RetryRequest::NoRetry,
        result_json: error_envelope(error),
        error_code: Some(OperationalCode::DatabaseError.to_string()),
        failed_reason: Some(message.clone()),
        attempt: AttemptFailure {
            kind: AttemptFailureKind::WorkerFailure,
            error_message: Some(message.clone()),
            failed_reason: Some(message),
        },
        placement: attempt_placement,
    }
}

/// The failed attempt of a start that the database refused for good: the
/// code `START_REFUSED`, the retry the task's policy admits for it (at the
/// same class, after the policy's backoff), with Python's error `data`
/// (`task_id` and `worker_id`), and `attempt_placement`. No task code ran.
/// The task's failed reason is not written. Pure.
pub(crate) fn refused_start_write(
    task: &ClaimedTask,
    worker_id: &str,
    attempt_placement: AttemptPlacement,
) -> FinishFailedAttempt {
    killed_child_write(
        task,
        worker_id,
        OperationalCode::StartRefused.into(),
        START_REFUSED_MESSAGE.to_owned(),
        RetryPlacement::SameClass,
        attempt_placement,
    )
}

/// The failed attempt of a child the worker killed or lost: the code of
/// the end, the retry the policy admits for it, at `placement`, with
/// Python's error `data`: `task_id` and `worker_id` (Python
/// `_recover_worker_future_failure`). The attempt records `message` as its
/// message and its failed reason, and `attempt_placement`; the task's failed
/// reason is not written (Python `_write_ended_attempt`). Pure.
pub fn killed_child_write(
    task: &ClaimedTask,
    worker_id: &str,
    code: BuiltInTaskCode,
    message: String,
    placement: RetryPlacement,
    attempt_placement: AttemptPlacement,
) -> FinishFailedAttempt {
    let code_text = code.as_str().to_owned();
    let mut error = TaskError::built_in(code, message.clone());
    error.data = Some(crate::core::codec::JsonText::of_engine_value(
        &serde_json::json!({
            "task_id": task.task_id.to_string(),
            "worker_id": worker_id,
        }),
    ));
    FinishFailedAttempt {
        task_id: task.task_id,
        fence: fence(task, worker_id),
        retry: retry_request(task, Some(&code_text), placement),
        result_json: error_envelope(error),
        error_code: Some(code_text),
        failed_reason: None,
        attempt: AttemptFailure {
            kind: AttemptFailureKind::Failed,
            error_message: Some(message.clone()),
            failed_reason: Some(message),
        },
        placement: attempt_placement,
    }
}

/// The two forms of one crash-recovery write (Python stage `FUTURE`).
#[derive(Debug, Clone, PartialEq)]
pub struct CrashRecoveryWrites {
    /// The first send.
    pub first: FinishFailedAttempt,
    /// Each send after a database error that may clear: the same code,
    /// retry, fence and error `data`, with [`CRASH_RECOVERY_RETRY_PREFIX`]
    /// before the message of `first`.
    pub retry: FinishFailedAttempt,
}

/// The crash-recovery writes of a child the worker killed or lost: two
/// [`killed_child_write`]s, with `message` on the first send and with
/// `Retry after future-stage finalize error: <message>` on each send after
/// a database error, both with `attempt_placement`. Pure.
pub fn crash_recovery_writes(
    task: &ClaimedTask,
    worker_id: &str,
    code: BuiltInTaskCode,
    message: String,
    placement: RetryPlacement,
    attempt_placement: AttemptPlacement,
) -> CrashRecoveryWrites {
    let retry_message = format!("{CRASH_RECOVERY_RETRY_PREFIX}{message}");
    CrashRecoveryWrites {
        first: killed_child_write(
            task,
            worker_id,
            code.clone(),
            message,
            placement,
            attempt_placement,
        ),
        retry: killed_child_write(
            task,
            worker_id,
            code,
            retry_message,
            placement,
            attempt_placement,
        ),
    }
}

/// The `TASK_TIMEOUT` write of an attempt that reached `timeout`, with
/// Python's error `data`: `task_id`, `timeout_ms`, and, for a shared async
/// run, `cancel_end` (Python `_settle_timed_out_row`). The attempt records
/// the timeout text as its message and its failed reason, and
/// `attempt_placement`; the task's failed reason is not written (Python
/// `_write_ended_attempt`). Pure.
pub fn timeout_write(
    task: &ClaimedTask,
    worker_id: &str,
    timeout: TaskTimeoutMs,
    placement: RetryPlacement,
    cancel: TimeoutCancel,
    attempt_placement: AttemptPlacement,
) -> FinishFailedAttempt {
    let code: BuiltInTaskCode = OutcomeCode::TaskTimeout.into();
    let code_text = code.as_str().to_owned();
    let message = timeout_message(timeout);
    let mut error = TaskError::built_in(code, message.clone());
    error.data = Some(crate::core::codec::JsonText::of_engine_value(
        &timeout_data(task.task_id, timeout, cancel),
    ));
    FinishFailedAttempt {
        task_id: task.task_id,
        fence: fence(task, worker_id),
        retry: retry_request(task, Some(&code_text), placement),
        result_json: error_envelope(error),
        error_code: Some(code_text),
        failed_reason: None,
        attempt: AttemptFailure {
            kind: AttemptFailureKind::Failed,
            error_message: Some(message.clone()),
            failed_reason: Some(message),
        },
        placement: attempt_placement,
    }
}

/// The message of the `TASK_TIMEOUT` write of an attempt that reached
/// `timeout`. Pure.
fn timeout_message(timeout: TaskTimeoutMs) -> String {
    format!("Task exceeded timeout_ms={}", timeout.get())
}

/// The `data` of a `TASK_TIMEOUT` error. `cancel_end` is set for a shared
/// async run and for no other run. Pure.
fn timeout_data(task_id: Uuid, timeout: TaskTimeoutMs, cancel: TimeoutCancel) -> serde_json::Value {
    let mut data = serde_json::json!({
        "task_id": task_id.to_string(),
        "timeout_ms": timeout.get(),
    });
    match cancel {
        TimeoutCancel::Ended(end) => {
            data["cancel_end"] = serde_json::Value::from(end.as_str());
        }
        TimeoutCancel::NoSignal => {}
    }
    data
}

/// The crash-recovery writes of an attempt that reached `timeout` and whose
/// `TASK_TIMEOUT` write failed on every retry: the same code and placement,
/// with a message that names the failed writes, and with the `data` of
/// crash recovery (Python `_recover_timed_out_row`), with
/// `attempt_placement`. Pure.
pub fn timeout_recovery_writes(
    task: &ClaimedTask,
    worker_id: &str,
    timeout: TaskTimeoutMs,
    placement: RetryPlacement,
    attempt_placement: AttemptPlacement,
) -> CrashRecoveryWrites {
    crash_recovery_writes(
        task,
        worker_id,
        OutcomeCode::TaskTimeout.into(),
        format!(
            "Task reached timeout_ms={}, and the TASK_TIMEOUT write failed {} times",
            timeout.get(),
            TIMEOUT_WRITE_SENDS.get(),
        ),
        placement,
        attempt_placement,
    )
}

/// The stored form of a success value (`TaskResult::Ok`), with the value
/// text kept byte for byte, in a buffer of its own length. Pure.
///
/// The envelope is written two times: to [`WrittenBytes`] for its length,
/// then into a buffer of that length. A buffer that grows while the value
/// is written can reach two times the length of the envelope.
///
/// Errors: the diagnosis of a value that is not JSON, or of an envelope that
/// does not write; the caller fails the task with
/// `WORKER_SERIALIZATION_ERROR`.
fn ok_envelope(value: &str) -> Result<String, String> {
    let raw = serde_json::from_str::<&RawValue>(value).map_err(|error| error.to_string())?;
    let envelope = TaskResult::Ok(raw);
    let mut length = WrittenBytes::default();
    serde_json::to_writer(&mut length, &envelope).map_err(|error| error.to_string())?;
    let mut stored = Vec::with_capacity(length.count());
    serde_json::to_writer(&mut stored, &envelope).map_err(|error| error.to_string())?;
    String::from_utf8(stored).map_err(|error| error.to_string())
}

/// A writer that keeps only the count of the bytes written to it: the
/// length of a text before the buffer of the text is made.
#[derive(Debug, Default)]
struct WrittenBytes(usize);

impl WrittenBytes {
    fn count(&self) -> usize {
        self.0
    }
}

impl std::io::Write for WrittenBytes {
    /// Adds the length of `bytes` to the count. Errors: `OutOfMemory` when
    /// the count would pass `usize::MAX`; the count does not change.
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.checked_add(bytes.len()).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "the written text is longer than usize::MAX bytes",
            )
        })?;
        Ok(bytes.len())
    }

    /// Nothing is buffered. Never fails.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A finalize batcher for an outcome writer under test: a worker pool of 5
/// connections (2 flushers) and a queue of 64 rows.
#[cfg(test)]
pub(crate) fn test_successes(
    broker: &Arc<PostgresBroker>,
    worker_id: &str,
) -> FinalizeBatcher<WorkerPoolSuccessWrite> {
    use crate::db::{PoolSizing, Reserve, WORKER_RESERVED_CONNECTIONS};
    use crate::worker::finalize_batch::FlusherBound;
    let sizing = PoolSizing::new(5, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
        .expect("a worker pool of 5 keeps batch connections");
    FinalizeBatcher::new(
        WorkerPoolSuccessWrite::new(Arc::clone(broker), worker_id.to_owned()),
        TEST_STATEMENT_BOUND,
        std::num::NonZeroUsize::new(64).expect("64 is not zero"),
        FlusherBound::of_worker_pool(&sizing).expect("a pool of 5 leaves 2 flushers"),
    )
}

/// The statement bound of the finalize batchers under test: a row with less
/// of its span left is written alone.
#[cfg(test)]
pub(crate) const TEST_STATEMENT_BOUND: Duration = Duration::from_secs(1);

/// The end-write span of the outcome writers under test: long enough for
/// four sends to a database that refuses each at once (0.5 s, 1 s and 2 s
/// waits between them).
#[cfg(test)]
pub(crate) const TEST_END_WRITE_SPAN: Duration = Duration::from_secs(4);

/// The worker process of an outcome writer under test.
#[cfg(test)]
pub(crate) fn test_claim_holder() -> ClaimHolder {
    ClaimHolder::of_process("test-host".to_owned(), 4242)
}

/// The holding of an outcome writer under test: held ends of 64 ends and
/// 64 MiB, and a span of [`TEST_END_WRITE_SPAN`] for held ends and for the
/// one send of an end that is not held.
#[cfg(test)]
pub(crate) fn test_holding() -> EndHolding {
    EndHolding::new(
        crate::worker::held_ends::test_held_ends(),
        crate::worker::end_write_span::HeldSpan::of_config(
            TEST_END_WRITE_SPAN,
            TEST_END_WRITE_SPAN,
        ),
        crate::worker::end_write_span::SingleSendSpan::of_config(
            TEST_END_WRITE_SPAN,
            TEST_END_WRITE_SPAN,
        ),
    )
}

/// The holding of an outcome writer under test whose worker has no held
/// results budget: every end gets one send, bounded by
/// [`TEST_END_WRITE_SPAN`].
#[cfg(test)]
pub(crate) fn test_holding_without_budget() -> EndHolding {
    const TEST_SEATS: std::num::NonZeroUsize = match std::num::NonZeroUsize::new(64) {
        Some(seats) => seats,
        None => panic!("64 is not zero"),
    };
    EndHolding::new(
        crate::worker::held_ends::HeldEnds::new(
            crate::worker::held_ends::HeldEndsCapacity::of_count(TEST_SEATS),
            crate::core::config::ResolvedHeldResults::NotHeld,
            crate::worker::reconnect_flush::LockRegains::new(),
            WorkerTelemetry::Off,
        ),
        crate::worker::end_write_span::HeldSpan::of_config(
            TEST_END_WRITE_SPAN,
            TEST_END_WRITE_SPAN,
        ),
        crate::worker::end_write_span::SingleSendSpan::of_config(
            TEST_END_WRITE_SPAN,
            TEST_END_WRITE_SPAN,
        ),
    )
}

/// The end of the plain success of `task_id` from the answer of its row in
/// the finalize batcher:
/// - applied, or applied before: finalized;
/// - the claim lost, the source state changed, or the row gone: refused;
/// - the batch statement failed: the failure of its error
///   ([`batch_write_failure`]);
/// - the span ended in the queue: the row is unchanged;
/// - the queue at its bound: the row is unchanged, and the refusal is
///   counted in `horsies.finalize.queue_full`;
/// - the worker stop cancelled the statement or the send: refused.
fn plain_success_end(
    task_id: Uuid,
    answer: RowAnswer,
    telemetry: &WorkerTelemetry,
) -> Result<FinalizeOutcome, FinalizeError> {
    match answer {
        Ok(
            TerminalizationOutcome::Applied { .. } | TerminalizationOutcome::AlreadyApplied { .. },
        ) => Ok(FinalizeOutcome::Finalized),
        Ok(
            TerminalizationOutcome::LostClaim { .. }
            | TerminalizationOutcome::SourceStateConflict { .. }
            | TerminalizationOutcome::TaskAbsent { .. },
        ) => Ok(FinalizeOutcome::Refused),
        Err(RowNotWritten::WriteFailed { error, .. }) => Err(FinalizeError {
            stage: FinalizeStage::Phase1Persist,
            task_id,
            message: format!("the batched success write failed: {error}"),
            failure: batch_write_failure(&error),
            leaf_refusal: error.history_leaf_refusal(),
        }),
        Err(RowNotWritten::SpanEndedInQueue) => Err(FinalizeError {
            stage: FinalizeStage::Phase1Persist,
            task_id,
            message: RowNotWritten::SpanEndedInQueue.to_string(),
            failure: WriteFailure::RowUnchanged,
            leaf_refusal: HistoryLeafRefusal::OtherCause,
        }),
        Err(full @ RowNotWritten::QueueFull { .. }) => {
            telemetry.finalize_queue_full();
            Err(FinalizeError {
                stage: FinalizeStage::Phase1Persist,
                task_id,
                message: full.to_string(),
                failure: WriteFailure::RowUnchanged,
                leaf_refusal: HistoryLeafRefusal::OtherCause,
            })
        }
        Err(stopped @ (RowNotWritten::StatementCancelledAtStop | RowNotWritten::NotSentAtStop)) => {
            Err(FinalizeError {
                stage: FinalizeStage::Phase1Persist,
                task_id,
                message: stopped.to_string(),
                failure: WriteFailure::Refused,
                leaf_refusal: HistoryLeafRefusal::OtherCause,
            })
        }
    }
}

/// The batching of the plain-success sends of one stage of an end
/// ([`RowBatching`]): batchable at the start of the stage; the answer of
/// each send sets it for the next send ([`RowBatching::after_answer`]). A
/// plain success has one stage, so it holds for the sends of the end. The
/// sends of a stage run one at a time, so no send waits for its lock.
pub(super) struct StageBatching(Mutex<RowBatching>);

impl StageBatching {
    /// The batching at the start of a stage: batchable.
    pub(super) fn batchable() -> StageBatching {
        StageBatching(Mutex::new(RowBatching::Batchable))
    }

    /// Send `row`, whose send ends by `span_end`, through `successes` with
    /// the batching that the earlier sends of the stage left, and keep the
    /// batching that its answer leaves for the next send. Returns the
    /// answer of the row.
    pub(super) async fn send<W: SuccessBatchWrite>(
        &self,
        successes: &FinalizeBatcher<W>,
        row: PlainSuccess,
        span_end: Instant,
    ) -> RowAnswer {
        let batching = *self.lock();
        let answer = successes.complete(row, span_end, batching).await;
        *self.lock() = batching.after_answer(&answer);
        answer
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RowBatching> {
        self.0
            .lock()
            .expect("no critical section of the stage batching panics, so its lock is not poisoned")
    }
}

/// What a failed batch write left for its rows. Pure.
fn batch_write_failure(error: &BatchWriteError) -> WriteFailure {
    match error {
        BatchWriteError::NotSent { transience, .. }
        | BatchWriteError::Refused { transience, .. } => match transience {
            Transience::Transient => WriteFailure::RowUnchanged,
            Transience::Permanent => WriteFailure::Refused,
        },
        BatchWriteError::CommitUnknown { .. } => WriteFailure::CommitUnknown,
        BatchWriteError::ContractBroken { .. } => WriteFailure::Refused,
    }
}

/// Request an early coverage pass on `wake` when `sent` is a send that the
/// database refused because a history leaf is missing
/// ([`HistoryLeafRefusal::LeafMissing`]). Every other outcome requests
/// nothing. Never waits.
pub(super) fn request_early_pass_on_missing_leaf<T>(
    wake: &EarlyCoverageWake,
    sent: &Result<T, FinalizeError>,
) {
    match sent {
        Err(FinalizeError {
            leaf_refusal: HistoryLeafRefusal::LeafMissing,
            ..
        }) => wake.request(),
        Err(FinalizeError {
            leaf_refusal: HistoryLeafRefusal::OtherCause,
            ..
        })
        | Ok(_) => {}
    }
}

/// The settlement of one release, from its one outcome. The release answers
/// each input row once, so another count is a defect.
fn released(task: &ClaimedTask, reason: &str, outcomes: &[(Uuid, ReleaseOutcome)]) -> Settlement {
    match outcomes {
        [(_, ReleaseOutcome::Released)] => {
            tracing::warn!(
                task_id = %task.task_id,
                attempt = task.retry.attempt().get(),
                trace_id = task.trace_id.log_field(),
                "Requeued worker-owned in-flight task {}: {reason}",
                task.task_id,
            );
            Settlement::Written(WrittenEnd::ClaimReleased)
        }
        [(_, ReleaseOutcome::NotHeld)] => {
            tracing::warn!(
                task_id = %task.task_id,
                attempt = task.retry.attempt().get(),
                trace_id = task.trace_id.log_field(),
                "Failed to requeue task {} (not owned or not requeueable): {reason}",
                task.task_id,
            );
            Settlement::NotHeld
        }
        other => unreachable!(
            "the release of one claim answered {} rows for task {}",
            other.len(),
            task.task_id
        ),
    }
}

/// The settlement of a release that failed: the claim lease or stale
/// recovery returns the row. A failure that may clear (sends spent, or a
/// commit that is unknown: a release that committed leaves the row PENDING)
/// is [`Settlement::LeftToRecovery`]; any other is
/// [`Settlement::WriteFailed`]. No attempt ran and no result exists, so this
/// is never a span that ended.
fn release_failed(task: &ClaimedTask, reason: &str, error: &BrokerError) -> Settlement {
    tracing::error!(
        task_id = %task.task_id,
        attempt = task.retry.attempt().get(),
        trace_id = task.trace_id.log_field(),
        error = %error,
        "DB error while requeueing task {} ({reason}): {error}",
        task.task_id,
    );
    match WriteFailure::of_broker_error(error) {
        WriteFailure::RowUnchanged | WriteFailure::CommitUnknown => Settlement::LeftToRecovery,
        WriteFailure::Refused => Settlement::WriteFailed,
    }
}

/// The phase-1 error of one send of the release of an unstarted attempt of
/// `task_id` that failed with `error`. Pure.
fn unstarted_release_error(task_id: Uuid, error: &BrokerError) -> FinalizeError {
    FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id,
        message: format!("the release of the unstarted attempt failed: {error}"),
        failure: WriteFailure::of_broker_error(error),
        leaf_refusal: HistoryLeafRefusal::of_broker_error(error),
    }
}

/// What the read of an end holds the end with: the holding of the worker
/// and the telemetry that counts an end that is not held.
pub(crate) struct ReadHolding<'a> {
    pub(crate) holding: &'a EndHolding,
    pub(crate) telemetry: &'a WorkerTelemetry,
}

impl ReadHolding<'_> {
    /// Hold an end whose stored payload is `needed` bytes.
    fn hold(&self, needed: ByteSize) -> WriteHold {
        WriteHold(self.holding.hold(needed, self.telemetry))
    }
}

/// Read `end` once: the result envelope of a reported result is parsed
/// here and nowhere else, into the write that records it, and the stored
/// envelope of a success is built here, once. Each end that the writer
/// writes is held here with `holding`, with the byte length of its stored
/// payload. The size of the envelope gets the warning of `payload_policy`.
/// Writes nothing.
pub(crate) fn read_attempt_end(
    task: &ClaimedTask,
    end: AttemptEnd,
    payload_policy: &PayloadPolicy,
    holding: &ReadHolding<'_>,
) -> ReadEnd {
    match end {
        AttemptEnd::NotDispatched(cause) => ReadEnd::NotDispatched(cause),
        AttemptEnd::StoppedBeforeRunning(StopReason::OwnershipUnconfirmed) => {
            ReadEnd::StartNotConfirmed {
                hold: holding.hold(UNSTARTED_RELEASE_STORED_BYTES),
            }
        }
        AttemptEnd::StoppedBeforeRunning(StopReason::StartRefused) => ReadEnd::StartRefused {
            hold: holding.hold(byte_size_of(START_REFUSED_MESSAGE.len())),
        },
        AttemptEnd::StoppedBeforeRunning(reason) => ReadEnd::StoppedBeforeRunning(reason),
        AttemptEnd::Result { envelope, start } => ReadEnd::Result {
            result: Box::new(read_result(task, envelope, payload_policy, holding)),
            start,
        },
        AttemptEnd::WorkerFailure { detail, start } => {
            let hold = holding.hold(byte_size_of(detail.as_str().len()));
            ReadEnd::WorkerFailure {
                detail,
                start,
                hold,
            }
        }
        AttemptEnd::TimedOut {
            timeout,
            retry,
            cancel,
            seen,
        } => ReadEnd::TimedOut {
            timeout,
            retry,
            cancel,
            seen,
            hold: holding.hold(byte_size_of(timeout_message(timeout).len())),
        },
        AttemptEnd::KilledForLoop {
            code,
            retry,
            reason,
        } => {
            let hold = holding.hold(byte_size_of(reason.as_str().len()));
            ReadEnd::KilledForLoop {
                code,
                retry,
                reason,
                hold,
            }
        }
        AttemptEnd::Crashed { reason } => {
            let hold = holding.hold(byte_size_of(reason.as_str().len()));
            ReadEnd::Crashed { reason, hold }
        }
        AttemptEnd::EndUnknown { pid } => ReadEnd::EndUnknown { pid },
        AttemptEnd::Cancelled(end) => ReadEnd::Cancelled(end),
        AttemptEnd::ClaimLost(end) => ReadEnd::ClaimLost(end),
    }
}

/// The read of a result envelope that a child reported, its write, and its
/// hold. A success value becomes its stored envelope here, once.
fn read_result(
    task: &ClaimedTask,
    envelope: ResultEnvelopeText,
    payload_policy: &PayloadPolicy,
    holding: &ReadHolding<'_>,
) -> ReadResult {
    // Warn-only: a result is never refused over size; the work is done.
    enforce_payload_policy(
        payload_policy,
        &task.task_name,
        PayloadKind::Result,
        envelope.byte_len(),
    );
    // The read borrows the envelope until the end of this statement; a task
    // error then takes the envelope along to its write.
    let read = match read_task_result_text(&envelope.to_text()) {
        Ok(TaskResultText::Ok(value)) => match ok_envelope(value.get()) {
            Ok(stored) => EnvelopeRead::Value(stored),
            Err(diagnosis) => EnvelopeRead::ValueNotStorable(diagnosis),
        },
        Ok(TaskResultText::Err(error)) => EnvelopeRead::TaskError(error),
        Err(refused) => EnvelopeRead::Unreadable(refused.to_string()),
    };
    let (read, write) = match read {
        EnvelopeRead::Value(stored) => {
            // The reported envelope drops before the stored envelope becomes
            // its shared copy, so the read holds at most two copies of the
            // result at a time. The shared copy is the one that the end keeps.
            drop(envelope);
            let envelope = Arc::<str>::from(stored);
            (ResultRead::Value, ReadWrite::Success { envelope })
        }
        EnvelopeRead::ValueNotStorable(diagnosis) => {
            (ResultRead::Value, ReadWrite::Undecodable { diagnosis })
        }
        EnvelopeRead::TaskError(error) => (
            ResultRead::TaskError(error.error_code.clone()),
            ReadWrite::TaskError { error, envelope },
        ),
        EnvelopeRead::Unreadable(diagnosis) => {
            (ResultRead::Unreadable, ReadWrite::Undecodable { diagnosis })
        }
    };
    let hold = holding.hold(write.stored_bytes());
    ReadResult { read, write, hold }
}

/// How a result envelope reads, holding no borrow of the envelope.
enum EnvelopeRead {
    /// The stored envelope of a success, with the value text byte for byte,
    /// in a buffer of its own length ([`ok_envelope`]).
    Value(String),
    /// A success value whose stored envelope does not build: the attempt
    /// fails with `WORKER_SERIALIZATION_ERROR`.
    ValueNotStorable(String),
    /// The task error of the envelope.
    TaskError(TaskError),
    /// The diagnosis of an envelope that does not read.
    Unreadable(String),
}

/// Writes the end of each attempt with the existing statements.
///
/// The plain successes go to the finalize batcher of the worker, which
/// writes them in batches; the worker stop closes it after the drain of the
/// outcome writes (`finalize_batch::stop::drain_then_close`). Each end that
/// the writer writes is held in the held ends of `holding` from its read to
/// the end of its write.
///
/// `W` writes each batch of the finalize batcher: the batched success
/// statement on the worker pool, or a scripted write in a test.
pub struct OutcomeWriter<
    W: crate::worker::finalize_batch::SuccessBatchWrite = WorkerPoolSuccessWrite,
> {
    broker: Arc<PostgresBroker>,
    /// The worker process, recorded on the attempt row of a start refused
    /// while its row is still CLAIMED.
    holder: ClaimHolder,
    /// Where phase 2 gets the spec of a sub-workflow child that it starts.
    child_specs: Arc<dyn ChildSpecSource>,
    worker_id: String,
    payload_policy: PayloadPolicy,
    successes: FinalizeBatcher<W>,
    /// The held ends, the span of a held end and the bound of the one send
    /// of an end that is not held.
    holding: EndHolding,
    /// Where each finalize write sent again, each end that is not held, and
    /// each span that ends are counted.
    telemetry: WorkerTelemetry,
    /// The wakes of the queues of released unstarted rows: one per queue
    /// per reclaim window.
    reclaim_wakes: ReclaimWakes,
    /// The wake of the early coverage pass of the worker's reaper: each
    /// end-write send that the database refused because a history leaf is
    /// missing requests it.
    coverage_wake: EarlyCoverageWake,
}

/// What one stage of an end write sends: its first write, the write of each
/// send after the first, the claimed-row rule, the stage, and the placement
/// of the attempt.
struct StageWrites<'a> {
    first: &'a PhaseOneWrite,
    retry: &'a PhaseOneWrite,
    claimed_row: ClaimedRowRule,
    stage: WriteStage,
    placement: AttemptPlacement,
}

impl<W: crate::worker::finalize_batch::SuccessBatchWrite> OutcomeWriter<W> {
    pub(crate) fn new(
        broker: Arc<PostgresBroker>,
        child_specs: Arc<dyn ChildSpecSource>,
        worker_id: String,
        payload_policy: PayloadPolicy,
        successes: FinalizeBatcher<W>,
        holding: EndHolding,
        holder: ClaimHolder,
    ) -> Self {
        Self {
            broker,
            holder,
            child_specs,
            worker_id,
            payload_policy,
            successes,
            holding,
            telemetry: WorkerTelemetry::Off,
            reclaim_wakes: ReclaimWakes::default(),
            coverage_wake: EarlyCoverageWake::new(),
        }
    }

    /// This writer, requesting an early coverage pass on `coverage_wake` for
    /// each end-write send that the database refused because a history leaf
    /// is missing (SQLSTATE `55H01`). The worker gives the wake that its
    /// reaper reads; without it, the requests reach no reaper.
    pub(crate) fn with_coverage_wake(self, coverage_wake: EarlyCoverageWake) -> Self {
        Self {
            coverage_wake,
            ..self
        }
    }

    /// This writer, counting in `telemetry` each finalize write sent again
    /// (`horsies.finalize.retries{stage}`), each end that is not held
    /// (`horsies.finalize.unheld_ends`) and each span that ends
    /// (`horsies.finalize.span_ended`).
    pub fn with_telemetry(self, telemetry: WorkerTelemetry) -> Self {
        Self { telemetry, ..self }
    }

    /// The held ends of this writer: a placement watch takes its hand-over
    /// from them.
    pub(crate) fn held_ends(&self) -> &crate::worker::held_ends::HeldEnds {
        self.holding.ends()
    }

    /// Write the end of one attempt whose placement this caller did not
    /// follow, then phase 2 when it is owed: the read of
    /// [`OutcomeWriter::read_end`], then [`OutcomeWriter::write_end`] with
    /// [`AttemptPlacement::NotObserved`].
    pub async fn settle(&self, task: &ClaimedTask, end: AttemptEnd) -> Settlement {
        let read = self.read_end(task, end);
        self.write_end(task, read, AttemptPlacement::NotObserved)
            .await
    }

    /// Read `end` once ([`read_attempt_end`] with the payload policy and the
    /// holding of this writer). Holds the end; writes nothing.
    pub fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        read_attempt_end(
            task,
            end,
            &self.payload_policy,
            &ReadHolding {
                holding: &self.holding,
                telemetry: &self.telemetry,
            },
        )
    }

    /// Write the end that `end` holds, then phase 2 when it is owed. The
    /// attempt row of the end keeps `placement`; a release writes no attempt
    /// row. The hold of the end drops when phase 1 ends, before phase 2.
    pub async fn write_end(
        &self,
        task: &ClaimedTask,
        end: ReadEnd,
        placement: AttemptPlacement,
    ) -> Settlement {
        match end {
            ReadEnd::NotDispatched(cause) => self.release(task, &cause.to_string()).await,
            ReadEnd::EndUnknown { pid } => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    pid = pid.get(),
                    "the exit of the task's child was not seen; recovery decides the row",
                );
                Settlement::LeftToRecovery
            }
            ReadEnd::Cancelled(end) => {
                tracing::debug!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    end = ?end,
                    "an operator cancelled the task while it ran; the cancel recorded its attempt",
                );
                Settlement::RecordedByCancel
            }
            ReadEnd::ClaimLost(end) => {
                tracing::info!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    end = ?end,
                    "the claim of the task was lost while it ran; nothing is written for the \
                     attempt",
                );
                Settlement::NotHeld
            }
            ReadEnd::StoppedBeforeRunning(reason) => self.after_stop(task, reason).await,
            ReadEnd::StartNotConfirmed { hold } => self.release_unstarted(task, hold).await,
            ReadEnd::StartRefused { hold } => {
                // A refusal of this charge for good settles as WriteFailed
                // and releases nothing: a CLAIMED row waits for its claim
                // lease, a RUNNING row for stale recovery.
                let write = refused_start_write(task, &self.worker_id, placement);
                self.phase_one(
                    task,
                    &PhaseOneWrite::Failure(write),
                    ClaimedRowRule::Charge,
                    placement,
                    hold.0,
                )
                .await
            }
            ReadEnd::Result { result, .. } => {
                let ReadResult { write, hold, .. } = *result;
                let write = write.into_phase_one(task, &self.worker_id, placement);
                self.phase_one(task, &write, ClaimedRowRule::Refuse, placement, hold.0)
                    .await
            }
            ReadEnd::WorkerFailure { detail, hold, .. } => {
                let write = worker_failure_write(task, &self.worker_id, detail.as_str(), placement);
                self.phase_one(
                    task,
                    &PhaseOneWrite::Failure(write),
                    ClaimedRowRule::Refuse,
                    placement,
                    hold.0,
                )
                .await
            }
            ReadEnd::TimedOut {
                timeout,
                retry,
                cancel,
                hold,
                ..
            } => {
                self.timed_out(task, timeout, retry, cancel, placement, hold.0)
                    .await
            }
            ReadEnd::KilledForLoop {
                code,
                retry,
                reason,
                hold,
            } => {
                let writes = crash_recovery_writes(
                    task,
                    &self.worker_id,
                    code.code().into(),
                    reason.into_string(),
                    retry,
                    placement,
                );
                self.crash_recovery(task, writes, placement, hold.0, StageStart::First)
                    .await
            }
            ReadEnd::Crashed { reason, hold } => {
                let writes = crash_recovery_writes(
                    task,
                    &self.worker_id,
                    OperationalCode::WorkerCrashed.into(),
                    reason.into_string(),
                    RetryPlacement::SameClass,
                    placement,
                );
                self.crash_recovery(task, writes, placement, hold.0, StageStart::First)
                    .await
            }
        }
    }

    /// The `TASK_TIMEOUT` write, at most [`TIMEOUT_WRITE_SENDS`] sends within
    /// the span of `hold`. When those sends all failed with an error that may
    /// clear, crash recovery writes `TASK_TIMEOUT` at the same placement
    /// within the rest of the span (Python `_after_the_last_retry`,
    /// `_recover_timed_out_row`). A write that no send can clear ends at
    /// once: crash recovery would send the same statement. Crash recovery
    /// sends nothing when the span ended with the last send of the
    /// `TASK_TIMEOUT` write.
    async fn timed_out(
        &self,
        task: &ClaimedTask,
        timeout: TaskTimeoutMs,
        placement: RetryPlacement,
        cancel: TimeoutCancel,
        attempt_placement: AttemptPlacement,
        hold: EndHold,
    ) -> Settlement {
        let write = PhaseOneWrite::Failure(timeout_write(
            task,
            &self.worker_id,
            timeout,
            placement,
            cancel,
            attempt_placement,
        ));
        let writes = StageWrites {
            first: &write,
            retry: &write,
            claimed_row: ClaimedRowRule::Release,
            stage: WriteStage::TimeoutWrite,
            placement: attempt_placement,
        };
        let outcome = self
            .send_stage(
                task,
                &writes,
                &hold,
                StageStart::First,
                StageSends::AtMost(TIMEOUT_WRITE_SENDS),
            )
            .await;
        let spent = match outcome {
            StageOutcome::StageSendsSpent(spent) => spent,
            StageOutcome::Applied(_)
            | StageOutcome::Refused { .. }
            | StageOutcome::SpanEnded(_) => {
                return self.settle_stage(task, &writes, hold, outcome).await;
            }
        };
        tracing::error!(
            task_id = %task.task_id,
            attempt = task.retry.attempt().get(),
            trace_id = task.trace_id.log_field(),
            error = %spent.error,
            "every retry of the TASK_TIMEOUT write failed: {}; crash recovery writes the row",
            spent.error,
        );
        let recovery =
            timeout_recovery_writes(task, &self.worker_id, timeout, placement, attempt_placement);
        self.crash_recovery(
            task,
            recovery,
            attempt_placement,
            hold,
            StageStart::After(spent),
        )
        .await
    }

    /// One send of `write` within the time left in its span; its attempt row
    /// keeps `placement`. A plain success joins the next batch, and the
    /// statement that carries it ends by its span end. The send borrows the
    /// payload of `write`: a workflow success and a plain success clone the
    /// pointer of the envelope, a failure binds the text of its command.
    async fn write_once(
        &self,
        task: &ClaimedTask,
        write: &PhaseOneWrite,
        claimed_row: ClaimedRowRule,
        placement: AttemptPlacement,
        send: EndSend,
        batching: &StageBatching,
    ) -> Result<PhaseOneOutcome, FinalizeError> {
        let task_origin = task.task_origin;
        let span_end = Instant::now() + send.span_left;
        let deadline = end_write_deadline(&self.broker, task.task_id, send.span_left)?;
        let command = match write {
            PhaseOneWrite::Success { envelope } => {
                let written = match task_origin {
                    TaskOrigin::GraphNode => {
                        persist_workflow_success(
                            &self.broker,
                            task.task_id,
                            fence(task, &self.worker_id),
                            envelope,
                            placement,
                            deadline,
                        )
                        .await
                    }
                    TaskOrigin::Plain => {
                        self.complete_plain_success(task, envelope, placement, span_end, batching)
                            .await
                    }
                };
                return written.map(PhaseOneOutcome::Finalize);
            }
            PhaseOneWrite::Undecodable { diagnosis } => {
                return persist_undecodable_result(
                    &self.broker,
                    task.task_id,
                    task.log(),
                    fence(task, &self.worker_id),
                    task_origin,
                    diagnosis,
                    placement,
                    deadline,
                )
                .await
                .map(PhaseOneOutcome::Finalize);
            }
            PhaseOneWrite::Failure(command) => command,
        };
        match claimed_row {
            ClaimedRowRule::Refuse => {
                persist_failed_attempt(&self.broker, command, task.log(), task_origin, deadline)
                    .await
                    .map(PhaseOneOutcome::Finalize)
            }
            ClaimedRowRule::Charge => persist_refused_start(
                &self.broker,
                command,
                &self.holder,
                task.log(),
                task_origin,
                deadline,
            )
            .await
            .map(PhaseOneOutcome::Finalize),
            ClaimedRowRule::Release => {
                persist_unreported_attempt(&self.broker, command, task.log(), task_origin, deadline)
                    .await
                    .map(|written| match written {
                        UnreportedAttemptWrite::ClaimReleased => PhaseOneOutcome::ClaimReleased,
                        UnreportedAttemptWrite::Written(outcome) => {
                            PhaseOneOutcome::Finalize(outcome)
                        }
                    })
            }
        }
    }

    /// The success of a plain task: its row, with the shared `envelope`,
    /// joins the next batch of the finalize batcher by the batching that the
    /// earlier sends of its stage left (`batching`), and the statement that
    /// carries it ends by `span_end`. Returns after the statement of the
    /// row's batch returned. A plain success owes no phase 2: its capacity
    /// wake commits with the row.
    ///
    /// Errors: a [`FinalizeError`] of phase 1, with what the batch write
    /// left ([`WriteFailure`]): an unknown outcome, and a reply after a
    /// cancelled wait for synchronous replication, is
    /// [`WriteFailure::CommitUnknown`] (the replay finds the row
    /// `AlreadyApplied` when it committed, and its own commit waits for the
    /// standbys). A batcher queue at its bound
    /// ([`RowNotWritten::QueueFull`]) leaves the row unchanged
    /// ([`WriteFailure::RowUnchanged`]) and is counted in
    /// `horsies.finalize.queue_full`: a held end sends again within its
    /// span, an end that is not held ends its span.
    async fn complete_plain_success(
        &self,
        task: &ClaimedTask,
        envelope: &Arc<str>,
        placement: AttemptPlacement,
        span_end: Instant,
        batching: &StageBatching,
    ) -> Result<FinalizeOutcome, FinalizeError> {
        let answer = batching
            .send(
                &self.successes,
                PlainSuccess {
                    task_id: task.task_id,
                    claimed_at: task.claimed_at,
                    result_json: Arc::clone(envelope),
                    placement,
                },
                span_end,
            )
            .await;
        plain_success_end(task.task_id, answer, &self.telemetry)
    }

    /// The write of phase 1 within the span of `hold`, each send the same
    /// write; then, with the hold dropped, phase 2 when owed.
    async fn phase_one(
        &self,
        task: &ClaimedTask,
        write: &PhaseOneWrite,
        claimed_row: ClaimedRowRule,
        placement: AttemptPlacement,
        hold: EndHold,
    ) -> Settlement {
        let writes = StageWrites {
            first: write,
            retry: write,
            claimed_row,
            stage: WriteStage::PhaseOne,
            placement,
        };
        let outcome = self
            .send_stage(
                task,
                &writes,
                &hold,
                StageStart::First,
                StageSends::WithinSpan,
            )
            .await;
        self.settle_stage(task, &writes, hold, outcome).await
    }

    /// A crash-recovery write under the claimed-row rule `RELEASE` within the
    /// span of `hold`, at `start` in the sends of its end: `writes.first`,
    /// then `writes.retry` on each send after it (Python
    /// `_retry_finalize_future`); then, with the hold dropped, phase 2 when
    /// owed.
    async fn crash_recovery(
        &self,
        task: &ClaimedTask,
        writes: CrashRecoveryWrites,
        placement: AttemptPlacement,
        hold: EndHold,
        start: StageStart,
    ) -> Settlement {
        let first = PhaseOneWrite::Failure(writes.first);
        let retry = PhaseOneWrite::Failure(writes.retry);
        let writes = StageWrites {
            first: &first,
            retry: &retry,
            claimed_row: ClaimedRowRule::Release,
            stage: WriteStage::CrashRecovery,
            placement,
        };
        let outcome = self
            .send_stage(task, &writes, &hold, start, StageSends::WithinSpan)
            .await;
        self.settle_stage(task, &writes, hold, outcome).await
    }

    /// Send one stage of `writes` within the span of `hold`
    /// ([`send_within_span`]): `writes.first`, then `writes.retry` after each
    /// error that may clear. Each send again is counted under its stage and
    /// logged. The plain-success sends of the stage share one
    /// [`StageBatching`]. Each send that the database refused because a
    /// history leaf is missing ([`HistoryLeafRefusal::LeafMissing`]) requests
    /// an early coverage pass of the worker's reaper.
    ///
    /// The send is boxed: its future holds every writer of phase 1, and
    /// `settle` builds this future at several call sites. Inline, a debug
    /// build needs more than a 2 MiB thread stack for one settlement.
    async fn send_stage(
        &self,
        task: &ClaimedTask,
        writes: &StageWrites<'_>,
        hold: &EndHold,
        start: StageStart,
        sends: StageSends,
    ) -> StageOutcome<PhaseOneOutcome> {
        let batching = StageBatching::batchable();
        let batching = &batching;
        let send = |send: EndSend| {
            let write = match send.number {
                0 => writes.first,
                _ => writes.retry,
            };
            Box::pin(async move {
                let sent = self
                    .write_once(
                        task,
                        write,
                        writes.claimed_row,
                        writes.placement,
                        send,
                        batching,
                    )
                    .await;
                request_early_pass_on_missing_leaf(&self.coverage_wake, &sent);
                sent
            })
        };
        let send_again = |again: SendAgain<'_>| {
            self.telemetry.finalize_retried(writes.stage);
            let error = again.error;
            let retry = again.sends;
            let wait = again.wait.as_secs_f64();
            match again.wait_end {
                WaitEnd::BeforeSpanEnd => tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?writes.stage,
                    retry,
                    error = %error,
                    "Finalize retry scheduled for task {} stage={} ({retry}) in {wait:.1}s: {error}",
                    task.task_id,
                    writes.stage.log_name(),
                ),
                WaitEnd::AtSpanEnd => tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?writes.stage,
                    retry,
                    error = %error,
                    "Finalize waits {wait:.1}s to the span end of task {} stage={} ({retry}); no timed retry follows, a lock regain can still wake it: {error}",
                    task.task_id,
                    writes.stage.log_name(),
                ),
            }
        };
        send_within_span(hold, start, sends, self.holding.ends(), send, send_again).await
    }

    /// The settlement of one stage that ended: phase 2 when the write owes
    /// it, else the named end of the write. `hold` drops before phase 2: the
    /// end is durable once phase 1 applied, so it no longer counts as held.
    async fn settle_stage(
        &self,
        task: &ClaimedTask,
        writes: &StageWrites<'_>,
        hold: EndHold,
        outcome: StageOutcome<PhaseOneOutcome>,
    ) -> Settlement {
        let written = match outcome {
            StageOutcome::Applied(written) => written,
            StageOutcome::Refused { error } => {
                tracing::error!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?writes.stage,
                    error = %error,
                    "Finalize stage will not be re-attempted ({}) stage={}: {error}",
                    task.task_id,
                    writes.stage.log_name(),
                );
                return Settlement::WriteFailed;
            }
            StageOutcome::SpanEnded(FailedSends {
                sends,
                left: last_send,
                error,
            }) => {
                tracing::error!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?writes.stage,
                    span = ?hold.span(),
                    hold = %hold,
                    sends,
                    last_send = ?last_send,
                    error = %error,
                    "the end-write span of task {} ended after {sends} sends, the last one \
                     {last_send:?} (stage={}): {error}; stale recovery decides the row",
                    task.task_id,
                    writes.stage.log_name(),
                );
                self.telemetry.end_write_span_ended();
                return Settlement::EndWriteSpanEnded(last_send);
            }
            StageOutcome::StageSendsSpent(spent) => unreachable!(
                "only a stage with a send bound spends its sends, and only the TASK_TIMEOUT \
                 write has one (task {}): {}",
                task.task_id, spent.error,
            ),
        };
        // Phase 1 ended with an answer: the end is written or refused, and
        // the held ends no longer count it.
        drop(hold);
        // `first` and `retry` are writes of one kind: both set one state.
        let terminal = writes.first.terminal_state();
        match written {
            PhaseOneOutcome::Finalize(FinalizeOutcome::Terminal {
                capacity_notified,
                phase_two,
            }) => {
                self.phase_two(task, capacity_notified, phase_two).await;
                Settlement::Written(WrittenEnd::Terminal(terminal))
            }
            PhaseOneOutcome::Finalize(FinalizeOutcome::Finalized) => {
                Settlement::Written(WrittenEnd::Terminal(terminal))
            }
            PhaseOneOutcome::Finalize(FinalizeOutcome::Retried {
                retry_count,
                next_retry_at,
            }) => Settlement::Written(WrittenEnd::RetryScheduled {
                retry_count,
                next_retry_at,
            }),
            PhaseOneOutcome::Finalize(FinalizeOutcome::Refused) => Settlement::NotHeld,
            PhaseOneOutcome::ClaimReleased => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    "the child was killed before the task ran; the claim went back to the queue",
                );
                Settlement::Written(WrittenEnd::ClaimReleased)
            }
        }
    }

    /// Phase 2 of one task. Boxed: the future of `run_phase2` holds the node
    /// finish and the parent advances, and `phase_one` and `after_stop`
    /// would each carry it inline.
    async fn phase_two(
        &self,
        task: &ClaimedTask,
        capacity_notified: bool,
        phase_two: PhaseTwoForm,
    ) {
        Box::pin(run_phase2(
            &self.broker,
            self.child_specs.as_ref(),
            Phase2Work {
                task_id: task.task_id,
                log: task.log(),
                queue_name: task.queue_name.clone(),
                task_origin: task.task_origin,
                capacity_notified,
                phase_two,
            },
        ))
        .await;
    }

    /// Release a claim that no child took: `horsies_release_claims`
    /// with placement `SAME_CLASS`, fenced to this worker and this claim
    /// generation. The row goes back to the queue in its class; a row in any
    /// other state is left alone. A database error that may clear sends the
    /// release again, at most [`RELEASE_SENDS`] sends in all; the release
    /// is not held and has no end-write span (a failed release loses no
    /// result: the claim lease returns the row). Its sends spent settle as
    /// [`Settlement::LeftToRecovery`], not counted as a span that ended.
    /// After an unknown outcome a released row answers `NotHeld` to the next
    /// send.
    async fn release(&self, task: &ClaimedTask, reason: &str) -> Settlement {
        let batch = match ReleaseBatch::new(&[(task.task_id, task.claimed_at)]) {
            Ok(batch) => batch,
            Err(refused) => unreachable!("one claim is a valid release batch: {refused}"),
        };
        let command = ReleaseClaims {
            worker_id: self.worker_id.clone(),
            batch,
            placement: ReleasePlacement::SameClass,
        };
        let mut sends: u32 = 1;
        loop {
            let sent = match self.broker.core_pools_for_write() {
                Ok((open, _write)) => {
                    release_claims(open.main(), self.broker.statement_log(), &command).await
                }
                Err(error) => Err(error),
            };
            let error = match sent {
                Ok(outcomes) => return released(task, reason, &outcomes),
                Err(error) => error,
            };
            match (error.is_retryable(), sends < RELEASE_SENDS) {
                (true, true) => {
                    tracing::warn!(
                        task_id = %task.task_id,
                        attempt = task.retry.attempt().get(),
                        trace_id = task.trace_id.log_field(),
                        send = sends,
                        max = RELEASE_SENDS,
                        error = %error,
                        "the release of the claim failed: {error}; sending it again",
                    );
                    tokio::time::sleep(Duration::from_secs_f64(phase_retry_delay(sends))).await;
                    sends += 1;
                }
                (_, _) => return release_failed(task, reason, &error),
            }
        }
    }

    /// Release the row of an attempt whose child ran no task code because
    /// its start was not confirmed: `horsies_release_unstarted_attempt`,
    /// fenced to this worker and this claim generation, sent within the span
    /// of `hold` ([`send_within_span`]). The row goes back to the queue in
    /// its class from CLAIMED (the start did not commit) or from RUNNING
    /// with no finalizing marker (the start committed and its reply was
    /// lost), with no attempt charged; a row in any other state is left
    /// alone. A released row is not claimed again before its reclaim wait
    /// ([`reclaim_delay`], chosen once for every send of the release); its
    /// queue is woken when the wait ends, at most once per queue per reclaim
    /// window ([`ReclaimWakes`]).
    ///
    /// A RUNNING row has no claim lease to return it, so this release is an
    /// end of the attempt under the end-write span, not under
    /// [`RELEASE_SENDS`]. Each send again counts in `horsies.finalize.retries`
    /// under the stage [`WriteStage::UnstartedRelease`]. Settlements: a
    /// release is [`WrittenEnd::ClaimReleased`], counted in
    /// `horsies.finalize.unstarted_released` with the state it left;
    /// `NOT_HELD` is [`Settlement::NotHeld`] (after an unknown outcome of an
    /// earlier send, a released row answers so, and is not counted); an
    /// error that no send can clear is
    /// [`Settlement::WriteFailed`]; a span that ends is
    /// [`Settlement::EndWriteSpanEnded`], and stale recovery decides the row.
    async fn release_unstarted(&self, task: &ClaimedTask, hold: WriteHold) -> Settlement {
        let claim = fence(task, &self.worker_id);
        let reclaim_wait = reclaim_delay();
        let send =
            |send: EndSend| Box::pin(self.release_unstarted_once(task, &claim, reclaim_wait, send));
        self.release_unstarted_with(task, hold, reclaim_wait, send)
            .await
    }

    /// [`OutcomeWriter::release_unstarted`] with `send` as one send of the
    /// release with the reclaim wait `reclaim_wait`: the sends within the
    /// span of `hold`, each send again counted and logged, then the
    /// settlement. A test scripts `send`.
    pub(super) async fn release_unstarted_with<S, Fut>(
        &self,
        task: &ClaimedTask,
        hold: WriteHold,
        reclaim_wait: Duration,
        send: S,
    ) -> Settlement
    where
        S: FnMut(EndSend) -> Fut,
        Fut: Future<Output = Result<UnstartedRelease, FinalizeError>>,
    {
        let WriteHold(hold) = hold;
        let stage = WriteStage::UnstartedRelease;
        let send_again = |again: SendAgain<'_>| {
            self.telemetry.finalize_retried(stage);
            let error = again.error;
            let retry = again.sends;
            let wait = again.wait.as_secs_f64();
            match again.wait_end {
                WaitEnd::BeforeSpanEnd => tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?stage,
                    retry,
                    error = %error,
                    "Finalize retry scheduled for task {} stage={} ({retry}) in {wait:.1}s: {error}",
                    task.task_id,
                    stage.log_name(),
                ),
                WaitEnd::AtSpanEnd => tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    stage = ?stage,
                    retry,
                    error = %error,
                    "Finalize waits {wait:.1}s to the span end of task {} stage={} ({retry}); no timed retry follows, a lock regain can still wake it: {error}",
                    task.task_id,
                    stage.log_name(),
                ),
            }
        };
        let outcome = send_within_span(
            &hold,
            StageStart::First,
            StageSends::WithinSpan,
            self.holding.ends(),
            send,
            send_again,
        )
        .await;
        let settled = self.settle_unstarted_release(task, &hold, reclaim_wait, outcome);
        // The release ended with an answer, a refusal or the span end: the
        // held ends no longer count it.
        drop(hold);
        settled
    }

    /// One send of the release of an unstarted attempt of `task` at `claim`,
    /// with the reclaim wait `reclaim_wait` and the end-write deadline of
    /// `send`.
    ///
    /// Errors: a phase-1 [`FinalizeError`], with what the send left
    /// ([`WriteFailure::of_broker_error`]).
    async fn release_unstarted_once(
        &self,
        task: &ClaimedTask,
        claim: &OwnedClaim,
        reclaim_wait: Duration,
        send: EndSend,
    ) -> Result<UnstartedRelease, FinalizeError> {
        let deadline = end_write_deadline(&self.broker, task.task_id, send.span_left)?;
        let (open, _write) = self
            .broker
            .core_pools_for_write()
            .map_err(|error| unstarted_release_error(task.task_id, &error))?;
        release_unstarted_attempt(
            open.main(),
            self.broker.statement_log(),
            task.task_id,
            claim,
            reclaim_wait,
            deadline,
        )
        .await
        .map_err(|error| unstarted_release_error(task.task_id, &error))
    }

    /// The settlement of the sends of the release of an unstarted attempt,
    /// with its log line and its count. `hold` is the hold of the release,
    /// for the log line of a span that ended; a release wakes the queue of
    /// the row once `reclaim_wait` passed ([`ReclaimWakes::wake_when_due`]).
    fn settle_unstarted_release(
        &self,
        task: &ClaimedTask,
        hold: &EndHold,
        reclaim_wait: Duration,
        outcome: StageOutcome<UnstartedRelease>,
    ) -> Settlement {
        match outcome {
            StageOutcome::Applied(UnstartedRelease::Released(released)) => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    answer = released.answer(),
                    "the start of task {} was not confirmed and its child ran no task code; the \
                     unstarted attempt went back to the queue ({})",
                    task.task_id,
                    released.answer(),
                );
                self.telemetry.unstarted_released(released);
                // The row is due again after its reclaim wait: wake its
                // queue then, as a charged retry wakes it at its time; the
                // releases of one queue in one window share one wake.
                self.reclaim_wakes.wake_when_due(
                    &self.broker,
                    &task.queue_name,
                    task.task_id,
                    task.log(),
                    reclaim_wait,
                );
                Settlement::Written(WrittenEnd::ClaimReleased)
            }
            StageOutcome::Applied(UnstartedRelease::NotHeld) => {
                tracing::warn!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    answer = "NOT_HELD",
                    "the start of task {} was not confirmed; the release answered NOT_HELD: \
                     another claim or recovery moved the row, or an earlier send of this release \
                     applied before its reply was lost; the release left the row as it is",
                    task.task_id,
                );
                Settlement::NotHeld
            }
            StageOutcome::Refused { error } => {
                tracing::error!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    error = %error,
                    "the release of the unstarted attempt of task {} will not be sent again: \
                     {error}",
                    task.task_id,
                );
                Settlement::WriteFailed
            }
            StageOutcome::SpanEnded(FailedSends {
                sends,
                left: last_send,
                error,
            }) => {
                tracing::error!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    span = ?hold.span(),
                    hold = %hold,
                    sends,
                    last_send = ?last_send,
                    error = %error,
                    "the end-write span of the release of the unstarted attempt of task {} ended \
                     after {sends} sends, the last one {last_send:?}: {error}; stale recovery \
                     decides the row",
                    task.task_id,
                );
                self.telemetry.end_write_span_ended();
                Settlement::EndWriteSpanEnded(last_send)
            }
            StageOutcome::StageSendsSpent(spent) => unreachable!(
                "the release of an unstarted attempt sends within its span and has no send \
                 bound (task {}): {}",
                task.task_id, spent.error,
            ),
        }
    }

    /// The child stopped before RUNNING; no task code ran.
    ///
    /// - An expired workflow task replays phase 2.
    /// - An unconfirmed start is never here: the read gives it its own end
    ///   ([`ReadEnd::StartNotConfirmed`], written by
    ///   [`OutcomeWriter::release_unstarted`]). A refused start neither
    ///   ([`ReadEnd::StartRefused`], charged in phase 1).
    /// - A task whose node is not linked was not cancelled by the child's
    ///   stop before start, because the app turns the self-heal off: the row
    ///   stays CLAIMED for inspection.
    /// - Every other stop wrote what its case needs in the child; an
    ///   orphan that the child's stop function cancelled owes nothing more.
    async fn after_stop(&self, task: &ClaimedTask, reason: StopReason) -> Settlement {
        match (reason, task.task_origin) {
            (StopReason::TaskExpired, TaskOrigin::GraphNode) => {
                self.phase_two(task, false, PhaseTwoForm::NotKnown).await;
                Settlement::NothingOwed
            }
            (StopReason::OwnershipUnconfirmed, TaskOrigin::Plain | TaskOrigin::GraphNode) => {
                unreachable!(
                "the read of task {} gives an unconfirmed start the end StartNotConfirmed, never \
                 StoppedBeforeRunning",
                task.task_id,
            )
            }
            (StopReason::StartRefused, TaskOrigin::Plain | TaskOrigin::GraphNode) => unreachable!(
                "the read of task {} gives a refused start the end StartRefused, never \
                 StoppedBeforeRunning",
                task.task_id,
            ),
            (StopReason::NodeNotLinked, TaskOrigin::Plain | TaskOrigin::GraphNode) => {
                tracing::debug!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    trace_id = task.trace_id.log_field(),
                    "Task {} terminalization classified as no-op: ORPHAN_SELF_HEAL_DISABLED",
                    task.task_id,
                );
                Settlement::NothingOwed
            }
            (
                StopReason::ClaimLost | StopReason::WorkflowStopped | StopReason::OrphanCancelled,
                TaskOrigin::Plain | TaskOrigin::GraphNode,
            )
            | (StopReason::TaskExpired, TaskOrigin::Plain) => Settlement::NothingOwed,
        }
    }
}

impl<W: crate::worker::finalize_batch::SuccessBatchWrite> EndWrites for OutcomeWriter<W> {
    type Read = ReadEnd;

    fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        OutcomeWriter::read_end(self, task, end)
    }

    fn view(read: &ReadEnd) -> EndView<'_> {
        read.view()
    }

    fn write_end(
        &self,
        task: &ClaimedTask,
        read: ReadEnd,
        placement: AttemptPlacement,
    ) -> impl Future<Output = Settlement> + Send {
        OutcomeWriter::write_end(self, task, read, placement)
    }
}

#[cfg(test)]
mod plain_success_end_tests;
#[cfg(test)]
mod stored_envelope_tests;
