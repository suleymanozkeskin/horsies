//! What the executor gets for each claimed task, and the one closed type
//! for how an attempt ended (Python executor design, sections 5.5 and 8.7).

use std::fmt;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::child_exit::ChildExitShare;
use crate::worker::executor::protocol::{
    BodyEnd, CancelledBody, FailureDetail, ProcessId, ReportedResult, RunEnd, TaskInputText,
    TaskTimeoutMicros,
};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::task::retry::StoredOptions;
use perennial_core_model::core::trace_carrier::StoredTraceId;
use perennial_core_model::core::value_codec::CodecRoot;
use perennial_core_model::events::{
    AttemptNumber, AttemptStart, LostClaimEnd, MaxRetries, OperatorCancelEnd, RunTrace,
    SpanEndState,
};
use perennial_core_store::broker::claims::ClaimedAttempt;

/// Where a failed attempt's retry should be placed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetryPlacement {
    /// Retry on the task's declared execution class route.
    SameClass,
    /// Promote retry onto the `ISOLATED` route (culprit isolation / solo-at-once probation).
    Isolated,
}

/// The execution mode of a task row: the mode that the claim reads, the
/// budget that claims it and the kind of child that runs it. It is the one
/// execution mode type of the core, so a claimed row needs no conversion.
use perennial_core_model::core::task::ExecutionMode;

/// Whether a task is a node of a workflow: one type with the frames. A
/// workflow task owes phase 2 after its terminal write.
use crate::worker::executor::protocol::RunWorkflow;

/// The retry facts of a claimed row. They cannot change inside one claim
/// generation: only the two retry writers change `retry_count`, and both end
/// the generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryFacts {
    pub retry_count: i32,
    pub max_retries: i32,
}

impl RetryFacts {
    /// The attempt that this claim runs ([`attempt_of`]).
    pub fn attempt(&self) -> AttemptNumber {
        attempt_of(self.retry_count)
    }
}

impl RetryFacts {
    /// The retry budget of the row: `max_retries`, from 0 to
    /// `MAX_TASK_RETRIES` (the attempts of a row are at most 32,767).
    pub fn max_retries_allowed(&self) -> MaxRetries {
        match u32::try_from(self.max_retries)
            .ok()
            .and_then(|count| MaxRetries::try_from(count).ok())
        {
            Some(budget) => budget,
            None => unreachable!(
                "a claimed row holds max_retries from 0 to MAX_TASK_RETRIES: {}",
                self.max_retries
            ),
        }
    }
}

/// The attempt that a claim of a row with `retry_count` runs: the count
/// plus 1. The claim refuses a row with a count below 0; such a count here
/// reads as 0. Pure and total: a count of 0 to `i32::MAX` gives 1 to
/// `MAX_ATTEMPT`.
pub fn attempt_of(retry_count: i32) -> AttemptNumber {
    let from_zero = u32::try_from(retry_count).unwrap_or(0);
    match AttemptNumber::try_from(from_zero + 1) {
        Ok(attempt) => attempt,
        Err(outside) => unreachable!(
            "a retry count of 0 to i32::MAX gives an attempt of 1 to MAX_ATTEMPT: {outside}"
        ),
    }
}

/// One claimed row, as the executor needs it. The claim returns every
/// field; the stored options are read once, here, into typed values. The
/// task input travels apart ([`Claimed`]), so the executor can drop it once
/// the frame is sent while the outcome writer keeps this.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaimedTask {
    pub task_id: Uuid,
    pub task_name: String,
    pub queue_name: String,
    /// The timestamp when this attempt was claimed.
    pub claimed_at: DateTime<Utc>,
    /// The monotonic 0.9.0 claim generation fence of this attempt.
    pub claim_generation: i64,
    /// The timestamp committed by parent batch `begin`.
    pub begun_at: DateTime<Utc>,
    /// The retention class partition key of the task run.
    pub retention_class_id: i16,
    /// The task run origin code (`1..=7`).
    pub origin: i16,
    /// The class of the row. The budget that claimed it decides the child.
    pub execution: ExecutionMode,
    /// The workflow node that the task run is, from its claim: its frames
    /// and its span carry it.
    pub workflow: RunWorkflow,
    pub retry: RetryFacts,
    pub options: StoredOptions,
    /// The trace carrier that the send stored on the row. The run frame
    /// carries it to the child.
    pub trace: RunTrace,
    /// The trace id that the send stored on the row, for the log records of
    /// the attempt.
    pub trace_id: StoredTraceId,
    /// The codec root of the task run's tree
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]): the root of every
    /// value that the attempt's end writes.
    pub tree_root: CodecRoot,
    /// The idempotency key of the task run, for its end.
    pub key: perennial_core_store::broker::terminalization::RunKey,
    /// The first task run of the operation chain of the run
    /// ([`perennial_core_model::core::task::fencing::operation_chain_root`]): the run frame
    /// carries it to the body, which gives it as its operation key.
    pub operation_chain_root: Uuid,
    /// The rerun epoch, the origin and the root origin of the task run: the
    /// run frame carries them to the body.
    pub lineage: perennial_core_model::core::task::AttemptLineage,
}

impl ClaimedTask {
    /// The log fields of this attempt.
    pub fn log(&self) -> AttemptLog {
        AttemptLog {
            attempt: self.retry.attempt(),
            step: LoggedStep::from(self.workflow),
            trace_id: self.trace_id,
        }
    }
}

/// The log fields of one attempt besides its task id: the attempt number,
/// the step that it runs and the trace id of the send. Each log record of the
/// worker parent that names the task of an attempt carries all of them
/// (`attempt = log.attempt.get()`, `workflow_run_id = log.step.run_field()`,
/// `step_seq = log.step.seq_field()`, `trace_id = log.trace_id.log_field()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptLog {
    pub attempt: AttemptNumber,
    pub step: LoggedStep,
    pub trace_id: StoredTraceId,
}

impl AttemptLog {
    /// The log fields of the attempt `attempt` of a stored task run, from
    /// the columns of its rows. Pure.
    pub fn of_columns(attempt: i16, step: LoggedStep, trace_id: Option<Uuid>) -> Self {
        Self {
            attempt: attempt_of(i32::from(attempt) - 1),
            step,
            trace_id: match trace_id {
                Some(trace_id) => StoredTraceId::TraceId(*trace_id.as_bytes()),
                None => StoredTraceId::NoTraceId,
            },
        }
    }

    /// The log fields of a claimed attempt whose task run was not read: the
    /// claim row stores neither the step position nor a trace id. Pure.
    pub fn of_claim(claimed: &ClaimedAttempt) -> Self {
        let step = LoggedStep::of_claim(claimed.workflow_run_id);
        Self::of_columns(claimed.attempt, step, None)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl AttemptLog {
    /// The log fields of a first attempt of a task run that is no step and
    /// whose row stores no trace id.
    pub(crate) const FIRST_UNTRACED: Self = Self {
        attempt: AttemptNumber::SMALLEST,
        step: LoggedStep::NotAStep,
        trace_id: StoredTraceId::NoTraceId,
    };
}

/// A claimed row and its input.
#[derive(Debug, Clone, PartialEq)]
pub struct Claimed {
    pub task: ClaimedTask,
    pub input: TaskInputText,
}

/// Why a task never reached a child: no body of its attempt ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotRunCause {
    /// The worker is stopping.
    PoolStopping,
    /// No child could start.
    PoolFailed,
    /// Too many tasks wait for a slot (the pending limit).
    QueueFull,
    /// The task's route names a child kind this worker does not run.
    NoChildOfItsKind,
    /// The runner heartbeats failed closed: no beat would cover the task.
    RunnerBeatsFailedClosed,
}

impl fmt::Display for NotRunCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::PoolStopping => "the worker is stopping",
            Self::PoolFailed => "no child could start",
            Self::QueueFull => "too many tasks wait for a slot",
            Self::NoChildOfItsKind => "this worker runs no child of the task's kind",
            Self::RunnerBeatsFailedClosed => "the runner heartbeats of the worker failed closed",
        };
        f.write_str(text)
    }
}

/// How a shared async or an isolated run that passed its deadline ended in its
/// child, read from the child's frames. A run that ends at the kill of its child (the
/// worker killed it before the child reported) carries no cancel end
/// ([`TimeoutCancel::NoSignal`]): the design names no end for it, and the
/// `TASK_TIMEOUT` error data of 0.9.0 carries none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelEnd {
    /// The task and its work ended within the cancel grace after the cancel
    /// at the deadline: the child sent no `second_cancel`.
    ReturnedAfterSignal,
    /// Something of the run was alive after the cancel grace, and the child
    /// sent `second_cancel`.
    DroppedAfterGrace,
}

/// What the attempt of a run that passed its deadline records about the
/// cancel at that deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutCancel {
    /// A shared thread run, whose thread takes no cancel, or a run whose child
    /// was killed before it reported the end.
    NoSignal,
    /// A shared async or an isolated run: how it ended after the cancel at its
    /// deadline.
    Ended(CancelEnd),
}

/// How a run that got a stop request ended, as its slot saw it: a cancel, the
/// ending of its workflow run, or a stop of its step. The stop request left the
/// entry of the attempt in the queue, and the run ends only now: the worker
/// writes the end ([`super::outcome`]), and the end statement ends the run as
/// cancelled with the cause of the stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelledEnd {
    /// The child reported the end of the cancelled run (`run_cancelled`, or
    /// `shared_result` with `cancelled`), with the start of the attempt.
    ReportedByChild {
        end: OperatorCancelEnd,
        start: AttemptStart,
    },
    /// The worker killed the child after it sent the cancel and before the
    /// child reported the end: the hard stop after the cancel grace of an
    /// isolated run, the deadline, the drain deadline, a frame out of turn,
    /// a slot defect, or the kill of a shared child that no run in it had
    /// time left for. A child that was lost with no kill of its slot makes the
    /// run an occupant of its exit ([`AttemptEnd::LostWithChild`]).
    ChildKilled,
}

impl CancelledEnd {
    /// The end that a child reported for a cancelled run whose body `body`
    /// ran or not: `dropped` when a shared async child sent the second
    /// cancel for the run after the cancel signal. Pure.
    pub fn reported(
        body: CancelledBody,
        dropped: SecondCancelAfterSignal,
        start: AttemptStart,
    ) -> Self {
        let end = match (body, dropped) {
            (CancelledBody::NotStarted, _) => OperatorCancelEnd::BeforeBody,
            (CancelledBody::Ran, SecondCancelAfterSignal::Sent) => {
                OperatorCancelEnd::DroppedAfterGrace
            }
            (CancelledBody::Ran, SecondCancelAfterSignal::NotSent) => {
                OperatorCancelEnd::ReturnedAfterSignal
            }
        };
        Self::ReportedByChild { end, start }
    }
}

/// Whether a child sent the second cancel of a run after the operator
/// cancel signal: the run was alive after its cancel grace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecondCancelAfterSignal {
    NotSent,
    Sent,
}

/// What the body of a run returned, and the start of its attempt: the time
/// that the start write returned to the child. A body that ran had its
/// start written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyReturn {
    pub end: BodyEnd,
    pub started_at: DateTime<Utc>,
}

/// How one attempt ended in the executor. Each submitted task gets exactly
/// one. The outcome writer maps it to a 0.9.0 end or release statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptEnd {
    /// The task never reached a child; the row goes back to the queue.
    NotDispatched(NotRunCause),
    /// The task produced a value or a task error.
    Result {
        result: ReportedResult,
        start: AttemptStart,
    },
    /// The deadline decided. A result that came later was dropped. `seen`
    /// says whether the child reported the end of the run, with its start, or
    /// the worker killed the child after the deadline.
    TimedOut {
        timeout: TaskTimeoutMicros,
        retry: RetryPlacement,
        cancel: TimeoutCancel,
        seen: TimeoutSeen,
    },
    /// The child exited while the run was in it with no end of its own: the
    /// run ends with the child's exit, which the worker settles once for
    /// every occupant of the child. The exit was seen, or it was not seen
    /// until the seat lease of the child ended ([`super::SeatLeaseBound`]).
    LostWithChild(ChildExitShare),
    /// The worker stops while the exit of the killed child is not seen: the
    /// child may still run the task. Nothing is written: a reaper ends the
    /// attempt after the worker is declared dead.
    EndUnknown { pid: ProcessId },
    /// The body returned at a worker drain: it saw the stop request of the
    /// drain and left its attempt unfinished. The worker releases the begun
    /// attempt to the queue (`perennial_release_begun_attempt`): the attempt
    /// number and the retry count stay, and no retry is used.
    ReleasedAtDrain { start: AttemptStart },
    /// The run got a stop request while it ran (a cancel, the ending of its
    /// workflow run, or a stop of its step), and its body ended or its child is
    /// gone. The end statement ends the run as cancelled, whatever the body
    /// returned.
    Cancelled(CancelledEnd),
    /// The claim of the run was lost while it ran (recovery or another claim
    /// took the task), and the worker stopped the run. Nothing is written:
    /// the row belongs to recovery or to the later claim.
    ClaimLost(LostClaimEnd),
    /// A fresh-process confirmation that its begin did not begin: the begin
    /// took another case of its closed set (the claim was lost, the
    /// deadline passed, a stop request reached it, ...), or it failed. No
    /// child ran it; the submitter knows what its claim still owes.
    NotBegun,
}

/// How the worker learned that the deadline of a run ended it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutSeen {
    /// The child ended the run after its deadline and reported it with the
    /// start of the attempt: a shared child in a result frame
    /// (`end: TimedOut`), with `NotReported` when the deadline came before its
    /// start write returned, and an isolated child in `run_cancelled`. The
    /// attempt span of the child, when the child opened one, ends with the
    /// timeout.
    ReportedByChild { start: AttemptStart },
    /// The worker killed the child after the deadline: the child reported no
    /// end of the run, and its attempt span never ended.
    AtKill,
    /// As [`TimeoutSeen::AtKill`], and the exit of the child was not seen
    /// until its seat lease ended.
    AtKillExitNotSeen,
}

impl TimeoutSeen {
    /// The exit of the child that the end of the attempt stores beside its
    /// timeout: an exit that was not seen. Pure.
    pub const fn stored_exit(self) -> Option<ExitFacts> {
        match self {
            Self::ReportedByChild { .. } | Self::AtKill => None,
            Self::AtKillExitNotSeen => Some(ExitFacts {
                kind: ChildProcessExitKind::NotSeen,
                value: None,
            }),
        }
    }
}

/// The start of the loss text of a child lost with its exit seen: the error
/// message of the end of each occupant of the exit ([`super::child_exit`]).
pub const LOST_CHILD_REASON_PREFIX: &str = "Worker child lost: ";

/// What a child reported as the end of one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportedEnd {
    /// The end of the attempt: the task's result envelope.
    Attempt(AttemptEnd),
    /// The worker code of the child failed, not the task (`detail` names
    /// the failure): a seat defect. The slot kills the child, and every
    /// occupant of the child ends with seat end 25 and the exit facts of
    /// the child's exit.
    SeatDefect(FailureDetail),
}

#[cfg(any(test, feature = "test-support"))]
impl ReportedEnd {
    /// The end of the attempt of a test that reports one.
    ///
    /// # Panics
    ///
    /// At a seat defect: the test expected the end of an attempt.
    pub fn into_attempt(self) -> AttemptEnd {
        match self {
            Self::Attempt(end) => end,
            Self::SeatDefect(detail) => panic!("a seat defect, not an attempt end: {detail:?}"),
        }
    }
}

impl AttemptEnd {
    /// The end that a result frame reports: `end`, with the start `start`
    /// of the frame. Pure.
    pub fn reported(end: RunEnd, start: AttemptStart) -> ReportedEnd {
        match end {
            RunEnd::Result(result) => ReportedEnd::Attempt(Self::Result { result, start }),
            RunEnd::WorkerFailure(detail) => ReportedEnd::SeatDefect(detail),
            RunEnd::StoppedAtDrain => ReportedEnd::Attempt(Self::ReleasedAtDrain { start }),
        }
    }

    /// The end of a run whose body returned `returned` before its child
    /// ended, with the start of the attempt that the child reported. Pure.
    pub fn returned(returned: BodyReturn) -> ReportedEnd {
        let start = AttemptStart::Reported {
            started_at: returned.started_at,
        };
        match returned.end {
            BodyEnd::Result(result) => ReportedEnd::Attempt(Self::Result { result, start }),
            BodyEnd::WorkerFailure(detail) => ReportedEnd::SeatDefect(detail),
            BodyEnd::StoppedAtDrain => ReportedEnd::Attempt(Self::ReleasedAtDrain { start }),
        }
    }
}

/// The terminal state that an applied terminal write set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalState {
    /// A success write: the task is `COMPLETED`.
    Completed,
    /// A failed-attempt write with no retry: the task is `FAILED`.
    Failed,
}

/// What an applied write of an attempt end left the row in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WrittenEnd {
    /// The task is terminal. A replay that found its own committed write
    /// reads as the state of that write: a failed-attempt replay finds a
    /// committed retry as a lost claim, not as its own write.
    Terminal(TerminalState),
    /// The failed attempt scheduled a retry: the task is `PENDING` with
    /// `retry_count`, due at `next_retry_at`.
    RetryScheduled {
        retry_count: i32,
        next_retry_at: DateTime<Utc>,
    },
    /// The claim went back to the queue: the task is `PENDING` with the same
    /// retry count.
    ClaimReleased,
}

/// How the write of one attempt end settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    /// The statement applied (or a replay found its own write), and left
    /// the row as its [`WrittenEnd`] says.
    Written(WrittenEnd),
    /// The statement found the row not held by this claim and wrote nothing.
    NotHeld,
    /// Nothing was written: the worker stops, and a reaper ends the attempt
    /// after the worker is declared dead.
    LeftToRecovery,
    /// A stop request (a cancel, an ending, stop steps) reached the task
    /// while it ran, and its body stopped: the worker wrote the end, and the
    /// end statement recorded the run as `CANCELLED` with the stopper's
    /// cause.
    RecordedByCancel,
    /// The end was held for the worker's self-stop bound `T_self` and no
    /// send applied (each failed in a way that may clear): the worker stops
    /// by the liveness rule, and the row waits for the reaper. The state
    /// says what the sends left.
    EndWriteSpanEnded(SpanEndState),
    /// The end batcher closed at the worker stop before a send applied; the
    /// row waits for recovery. The state says what the sends left.
    EndBatcherClosed(SpanEndState),
    /// The end did not fit the held end store: nothing was sent, the worker
    /// stops by the liveness rule, and the row waits for the reaper.
    HeldEndsAtBound,
    /// The write failed with an error that no send can clear (the database
    /// refused the statement, or the value did not encode); the row waits
    /// for recovery.
    WriteFailed,
}

#[cfg(test)]
mod retry_budget_tests {
    use super::RetryFacts;

    /// A row of 100 attempts (above the 21 attempts that the run frame once
    /// held) gives the run frame its retry budget: no claimed row's budget
    /// is outside the frame's bound.
    #[test]
    fn a_row_of_one_hundred_attempts_gives_the_run_frame_its_retry_budget() {
        let last = RetryFacts {
            retry_count: 99,
            max_retries: 99,
        };
        assert_eq!(last.max_retries_allowed().get(), 99);
        assert_eq!(last.attempt().get(), 100);
    }

    /// The largest budget of a row (32,767 attempts) is in the frame's
    /// bound.
    #[test]
    fn the_largest_retry_budget_of_a_row_is_in_the_frame_bound() {
        let largest = RetryFacts {
            retry_count: 0,
            max_retries: 32_766,
        };
        assert_eq!(largest.max_retries_allowed().get(), 32_766);
    }
}
