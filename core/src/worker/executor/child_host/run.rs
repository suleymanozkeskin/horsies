//! One run in a Rust child: the start write, the refusal or the body, the
//! result envelope, the finalizing marker. The order is Python's (executor
//! design, section 4.8): start, user code, encode, marker, frame.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tracing::instrument::Instrumented;
use tracing::Instrument;
use uuid::Uuid;

use super::end_path::BlockingLatch;
use super::host::ChildApp;
use super::host_core::CORE_STOPPED_FLUSH_BOUND;
use super::link::{Flushed, FrameWriter};
use super::panic::{catch_body_panic, panic_error, CatchPanic};
use super::result_blocks::OkEnvelopeBlocks;
use super::role::as_blocking_body;
use super::run_lease::HeldRuns;
use super::run_work::{in_blocking_run, RunCancelSignal};
use crate::broker::child_writes::PRE_START_CONFIRM_ATTEMPTS;
use crate::broker::claims::{
    start_attempt as start_statement, RunWorkflow, StartAttempt, StartMiss, StartOutcome,
};
use crate::broker::start_failure::StartFailureKind;
use crate::broker::workflow_stop_before_start::stop_before_start;
use crate::broker::{BrokerError, OrphanSelfHeal, PostgresBroker, PrestartExpiry, StopBeforeStart};
use crate::core::codec::JsonText;
use crate::core::lifecycle::OwnedClaim;
use crate::core::task::error::{OperationalCode, TaskError};
use crate::core::task::execution::{MAX_CANCEL_GRACE_MS, MIN_CANCEL_GRACE_MS};
use crate::core::task::fencing::TaskAttempt;
use crate::core::task::fn_trait::{RawTaskResult, RegisteredTask, TaskModule};
use crate::core::task::result::TaskResult;
use crate::core::task::result_blocks::{
    result_over_bound_envelope_text, RefusedOutcome, ResultBlocks,
};
use crate::db::WorkDeadline;
use crate::events::{AttemptNumber, MaxRetries, QueueName};
use crate::worker::execution::{build_task_input, mark_task_finalizing, FinalizingMark};
use crate::worker::executor::protocol::{
    FailureDetail, ResultEnvelopeText, RunEnd, StopReason, StoredOptionsRefusal, TaskInputText,
    MAX_BODY_BYTES,
};
use crate::worker::retry::{MAX_TASK_TIMEOUT_MS, MIN_TASK_TIMEOUT_MS};

/// What every run of one child shares.
#[derive(Clone)]
pub(super) struct HostContext {
    pub(super) broker: Arc<PostgresBroker>,
    pub(super) app: Arc<ChildApp>,
    pub(super) pid: i32,
    pub(super) writer: FrameWriter,
    /// The runs that the child holds now, which the run lease watch reads.
    pub(super) held_runs: HeldRuns,
}

/// The facts of one run, from its run frame: the task, the claim that every
/// write fences on (`worker_id`, `claimed_at`), and the queue and the
/// attempt that the span of its body names.
#[derive(Debug, Clone)]
pub(super) struct RunFacts {
    pub(super) task_id: Uuid,
    pub(super) task_name: String,
    pub(super) queue_name: QueueName,
    pub(super) attempt: AttemptNumber,
    /// The retry budget of the task row.
    pub(super) max_retries: MaxRetries,
    pub(super) worker_id: String,
    pub(super) claimed_at: DateTime<Utc>,
    /// Whether the stop before start cancels the task when no node links it
    /// live; the run frame carries it.
    pub(super) orphan_self_heal: OrphanSelfHeal,
}

impl RunFacts {
    /// The attempt facts of the run: the task id, the attempt number and the
    /// retry budget. Its fencing token is the task id and the attempt number.
    pub(super) fn task_attempt(&self) -> TaskAttempt {
        TaskAttempt::new(self.task_id, self.attempt, self.max_retries)
    }
}

/// How the start write ended.
pub(super) enum Started {
    /// The row is RUNNING; `started_at` is the time that the start write
    /// returned (the database clock), and `workflow` the node that links
    /// the task, read with the node row that the start locked.
    Running {
        started_at: DateTime<Utc>,
        workflow: RunWorkflow,
    },
    Stopped(StopReason),
    /// The start statement, or the stop of a workflow task whose start
    /// missed, was refused for good ([`StartFailureKind::Refused`]). The
    /// run ends with [`StopReason::StartRefused`] ([`refused_start_end`]),
    /// and the worker charges the attempt.
    Refused(StartRefusal),
}

/// A start that was refused for good ([`StartFailureKind::Refused`]): the
/// server ran the start statement, or the stop of a workflow task whose
/// start missed, and refused it with a permanent SQLSTATE; or its answer
/// does not decode or breaks the function's contract. No task code ran. A
/// start that committed and whose answer does not decode leaves the row
/// RUNNING; every other refusal leaves it CLAIMED.
///
/// The run ends with [`StopReason::StartRefused`]: the worker charges the
/// attempt `START_REFUSED` under the retry policy of the task, from CLAIMED
/// or from RUNNING, fenced on the claim generation. A release with no
/// attempt charged would take the row again at once, with no bound. A
/// shared child ends only this run and serves on. An isolated child sends
/// the end with `ends_itself`, then ends itself with
/// [`CHILD_DEFECT_EXIT_CODE`] ([`flush_before_refused_start_exit`],
/// [`exit_after_refused_start`]).
pub(super) struct StartRefusal {
    pub(super) task_id: Uuid,
    pub(super) error: BrokerError,
}

/// The exit code of a child that met a defect in its own code (Python
/// `CHILD_DEFECT_EXIT_CODE`), and of an isolated child after a start that
/// was refused for good. It is not a code of the protocol: the worker reads
/// it as the end of a child that died.
pub(super) const CHILD_DEFECT_EXIT_CODE: i32 = 1;

/// The longest wait for the frames queued before an isolated child ends
/// after a refused start: the bound of the end after a stopped host core,
/// for the same local socket.
const REFUSED_START_FLUSH_BOUND: Duration = CORE_STOPPED_FLUSH_BOUND;

/// A write of the path of a missed start that failed, by the write.
enum MissPathFailure {
    /// The expiry of an owned claim whose deadline passed
    /// (`horsies_expire_owned_claim`). The run ends `OWNERSHIP_UNCONFIRMED`
    /// whatever the error: the released row is past its deadline, and no
    /// claim takes a row past `good_until`, so the release does not lead to
    /// another start.
    Expiry(BrokerError),
    /// The stop of a workflow task whose start missed
    /// (`horsies_run_task_stop_before_start`). The run ends as a
    /// failed start does ([`start_failed`]): a refusal for good is charged,
    /// so the next claim does not meet it again with no bound.
    WorkflowStop(BrokerError),
}

/// What the path of a missed start ended with.
enum MissedStart {
    /// The run ends before any task code, with this reason.
    Stop(StopReason),
    /// The workflow was resumed before the abandon: start the task again.
    WorkflowResumed,
}

/// The start write (Python `_confirm_until_not_resumed`,
/// `_confirm_ownership_and_set_running`): one `horsies_start_attempt`
/// statement sets the row RUNNING under the claim fence with its first
/// runner beat and, for a workflow task, its node. A miss runs the path of
/// its reason (`after_missed_start`) and the run ends before any task code.
/// A workflow resumed before the abandon starts the task again, at most
/// [`PRE_START_CONFIRM_ATTEMPTS`] times; then the run ends
/// `OWNERSHIP_UNCONFIRMED`.
///
/// Each attempt has its deadline ([`WorkDeadline::start_attempt`], Python
/// `RUNNING_ATTEMPT_TIMEOUT_S`): the start and its miss path end by it, and
/// a statement past it gets a cancel request, so the start does not commit
/// after the bound. One attempt takes at most
/// [`crate::broker::child_writes::START_ATTEMPT_END`].
///
/// A failed start statement ends by the kind of its error
/// ([`start_failed`], [`StartFailureKind::of`]): an unconfirmed start ends
/// the run `OWNERSHIP_UNCONFIRMED`; a start refused for good is
/// [`Started::Refused`]. A failed stop of a workflow task whose start
/// missed ends the same way; a failed expiry of a claim whose deadline
/// passed ends the run `OWNERSHIP_UNCONFIRMED` ([`MissPathFailure`]). The
/// child sends no write after a failed start: the worker releases the
/// unstarted attempt of an `OWNERSHIP_UNCONFIRMED` stop, from CLAIMED or
/// from RUNNING, and charges the attempt of a `START_REFUSED` stop.
pub(super) async fn start_attempt(context: &HostContext, facts: &RunFacts) -> Started {
    let command = StartAttempt::of_process(
        facts.task_id,
        OwnedClaim {
            worker_id: facts.worker_id.clone(),
            claimed_at: facts.claimed_at,
        },
        context.pid,
        context.app.hostname.clone(),
    );
    for _ in 0..PRE_START_CONFIRM_ATTEMPTS {
        let deadline = WorkDeadline::start_attempt();
        let outcome = match context.broker.core_pools_for_write() {
            Ok((open, _write)) => {
                start_statement(
                    open.main(),
                    context.broker.statement_log(),
                    &command,
                    deadline,
                )
                .await
            }
            Err(error) => Err(error),
        };
        let missed = match outcome {
            Ok(StartOutcome::Started {
                started_at,
                workflow,
            }) => {
                return Started::Running {
                    started_at,
                    workflow,
                }
            }
            Ok(StartOutcome::Missed(miss)) => {
                after_missed_start(context, facts, miss, deadline).await
            }
            Err(error) => return start_failed(facts.task_id, error),
        };
        match missed {
            Ok(MissedStart::Stop(reason)) => return Started::Stopped(reason),
            Ok(MissedStart::WorkflowResumed) => continue,
            Err(MissPathFailure::Expiry(error)) => {
                tracing::error!(
                    task_id = %facts.task_id,
                    "Failed to transition task {} to RUNNING: the expiry after the missed start \
                     failed: {error}",
                    facts.task_id,
                );
                return Started::Stopped(StopReason::OwnershipUnconfirmed);
            }
            Err(MissPathFailure::WorkflowStop(error)) => {
                return start_failed(facts.task_id, error);
            }
        }
    }
    tracing::warn!(
        task_id = %facts.task_id,
        "Task {} workflow was resumed on each of {PRE_START_CONFIRM_ATTEMPTS} start attempts; \
         the worker releases the claim",
        facts.task_id,
    );
    Started::Stopped(StopReason::OwnershipUnconfirmed)
}

/// The end of a start of `task_id` (the start statement, or the stop of a
/// workflow task whose start missed) that failed with `error`, by its kind
/// ([`StartFailureKind::of`]):
///
/// - [`StartFailureKind::Unconfirmed`] (nothing reached the server, a lost
///   reply, a cause that may clear, a server in read-only state): the run
///   ends `OWNERSHIP_UNCONFIRMED`, and the worker releases the unstarted
///   attempt with no charge. Logs an error.
/// - [`StartFailureKind::Refused`]: [`Started::Refused`]. Logs an error
///   with the task and the cause.
fn start_failed(task_id: Uuid, error: BrokerError) -> Started {
    match StartFailureKind::of(&error) {
        StartFailureKind::Unconfirmed => {
            tracing::error!(
                task_id = %task_id,
                "Failed to transition task {task_id} to RUNNING: {error}",
            );
            Started::Stopped(StopReason::OwnershipUnconfirmed)
        }
        StartFailureKind::Refused => {
            tracing::error!(
                task_id = %task_id,
                error = %error,
                "the start of task {task_id} was refused for good: {error}; no task code ran, \
                 and the worker charges the attempt START_REFUSED under the retry policy of the \
                 task",
            );
            Started::Refused(StartRefusal { task_id, error })
        }
    }
}

/// The end of a run whose start was refused for good. Pure.
pub(super) fn refused_start_end() -> RunEnd {
    RunEnd::StoppedBeforeRunning(StopReason::StartRefused)
}

/// Before an isolated child ends after the refused start `refusal`: log the
/// end with its cause, and wait for the frames queued before this call (the
/// result frame of the run included), at most [`REFUSED_START_FLUSH_BOUND`].
/// The caller then ends the child ([`exit_after_refused_start`]).
pub(super) async fn flush_before_refused_start_exit(context: &HostContext, refusal: &StartRefusal) {
    tracing::warn!(
        task_id = %refusal.task_id,
        error = %refusal.error,
        "the isolated child ends with exit code {CHILD_DEFECT_EXIT_CODE} after the refused start \
         of task {}: {}",
        refusal.task_id,
        refusal.error,
    );
    match tokio::time::timeout(REFUSED_START_FLUSH_BOUND, context.writer.flush()).await {
        Ok(Flushed::Written) => {}
        // The writer thread exits the process when its write fails.
        Ok(Flushed::WriterGone) => {}
        Err(_elapsed) => tracing::warn!(
            task_id = %refusal.task_id,
            "the frames of an isolated child whose start of task {} was refused were not \
             written within {} ms; the child exits",
            refusal.task_id,
            REFUSED_START_FLUSH_BOUND.as_millis(),
        ),
    }
}

/// End an isolated child after a refused start, with
/// [`CHILD_DEFECT_EXIT_CODE`], through the exit of the app. Does not
/// return.
pub(super) fn exit_after_refused_start(context: &HostContext) -> ! {
    context.app.exit.end(CHILD_DEFECT_EXIT_CODE)
}

/// The path of a start that missed, by its reason (Python
/// `_after_missed_start`):
///
/// | Reason | Path | Stop |
/// |---|---|---|
/// | `DeadlinePassed` | the expiry of the owned claim | `TaskExpired`, or `ClaimLost` when the expiry is refused |
/// | `NotHeld`, `LeaseExpired` | none | `ClaimLost` |
/// | `WorkflowPaused`, `WorkflowCancelled`, `WorkflowExpired`, `NodeNotLinked` | `horsies_run_task_stop_before_start` with the orphan self-heal of the run, one statement that judges the task again: the abandon and node reset, the cancel and node skip (a CANCELLED or EXPIRED workflow), or the orphan cancel | `WorkflowStopped`; a new start after a resume; `TaskExpired`, `OrphanCancelled`, `NodeNotLinked` or `ClaimLost` by what it found |
///
/// Each write of the path ends by `deadline`, the deadline of the start
/// attempt.
///
/// Errors: the [`BrokerError`] of a write of the path, by its write
/// ([`MissPathFailure`]); a write whose deadline passed first sends
/// nothing.
async fn after_missed_start(
    context: &HostContext,
    facts: &RunFacts,
    miss: StartMiss,
    deadline: WorkDeadline,
) -> Result<MissedStart, MissPathFailure> {
    match miss {
        StartMiss::DeadlinePassed => {
            match context
                .broker
                .expire_claimed_task_before_start(facts.task_id, &facts.worker_id, deadline)
                .await
                .map_err(MissPathFailure::Expiry)?
            {
                PrestartExpiry::Expired => {
                    tracing::info!(
                        task_id = %facts.task_id,
                        "Task {} expired before actual execution start; marked EXPIRED.",
                        facts.task_id,
                    );
                    Ok(MissedStart::Stop(StopReason::TaskExpired))
                }
                PrestartExpiry::NotExpired => Ok(claim_lost(facts)),
            }
        }
        StartMiss::NotHeld | StartMiss::LeaseExpired => Ok(claim_lost(facts)),
        StartMiss::RunPaused
        | StartMiss::RunCancelled
        | StartMiss::RunExpired
        | StartMiss::NodeNotLinked => stop_for_workflow(context, facts, miss, deadline)
            .await
            .map_err(MissPathFailure::WorkflowStop),
    }
}

/// The stop of a start whose claim is gone. Logs a warning (Python
/// `_claim_lost`).
fn claim_lost(facts: &RunFacts) -> MissedStart {
    tracing::warn!(
        task_id = %facts.task_id,
        "Task {} ownership lost - claim was reclaimed or status changed. Aborting execution to \
         prevent double-execution.",
        facts.task_id,
    );
    MissedStart::Stop(StopReason::ClaimLost)
}

/// Stop a workflow task whose start missed for a workflow reason (its
/// workflow stopped, or no node links it): one
/// `horsies_run_task_stop_before_start` statement on the main core
/// pool, as the start, within `deadline`, which judges the task again under
/// its own locks. With the orphan self-heal of the run on, a task that no
/// node links live is cancelled in the same statement (`OrphanCancelled`);
/// with it off the task ends `NodeNotLinked` and its row stays CLAIMED.
async fn stop_for_workflow(
    context: &HostContext,
    facts: &RunFacts,
    miss: StartMiss,
    deadline: WorkDeadline,
) -> Result<MissedStart, BrokerError> {
    tracing::info!(
        task_id = %facts.task_id,
        miss = miss.as_str(),
        "Blocking task {} execution before start - its workflow stopped",
        facts.task_id,
    );
    let fence = OwnedClaim {
        worker_id: facts.worker_id.clone(),
        claimed_at: facts.claimed_at,
    };
    let (open, _write) = context.broker.core_pools_for_write()?;
    let stop = stop_before_start(
        open.main(),
        context.broker.statement_log(),
        facts.task_id,
        &fence,
        facts.orphan_self_heal,
        deadline,
    )
    .await?;
    match stop {
        StopBeforeStart::Abandoned(_) | StopBeforeStart::Cancelled(_) => {
            Ok(MissedStart::Stop(StopReason::WorkflowStopped))
        }
        StopBeforeStart::Resumed => Ok(MissedStart::WorkflowResumed),
        StopBeforeStart::Expired(_) => {
            tracing::info!(
                task_id = %facts.task_id,
                "Task {} expired before actual execution start; marked EXPIRED.",
                facts.task_id,
            );
            Ok(MissedStart::Stop(StopReason::TaskExpired))
        }
        StopBeforeStart::OrphanCancelled(_) => Ok(MissedStart::Stop(StopReason::OrphanCancelled)),
        StopBeforeStart::NodeNotLinked => Ok(node_not_linked(facts)),
        StopBeforeStart::NotHeld(_) => Ok(claim_lost(facts)),
    }
}

/// The stop of a workflow task start whose node is not linked to the task,
/// with the orphan self-heal off: the stop wrote nothing, and the row stays
/// CLAIMED for inspection. Logs an error (Python
/// `clients/python/horsies/core/worker/child_runner.py`, the node check of
/// `_confirm_ownership_and_set_running`).
fn node_not_linked(facts: &RunFacts) -> MissedStart {
    tracing::error!(
        task_id = %facts.task_id,
        "Failed to update workflow_tasks to RUNNING for task {}",
        facts.task_id,
    );
    MissedStart::Stop(StopReason::NodeNotLinked)
}

/// The finalizing marker of a run that set its row RUNNING, within
/// [`crate::broker::child_writes::FINALIZING_MARKER_BOUND`] (Python
/// `FINALIZING_MARKER_TIMEOUT_S`): past it the marker is cancelled and not
/// written later, and the call ends within
/// [`crate::broker::child_writes::FINALIZING_MARKER_END`]. A failed write is
/// logged: the parent's write is fenced on its own.
pub(super) async fn mark_finalizing(context: &HostContext, facts: &RunFacts) {
    match mark_task_finalizing(
        &context.broker,
        facts.task_id,
        &facts.worker_id,
        facts.claimed_at,
    )
    .await
    {
        Ok(FinalizingMark::Marked) => {}
        Ok(FinalizingMark::NotHeld) => {
            tracing::debug!(task_id = %facts.task_id, "finalizing marker skipped: the claim changed");
        }
        Err(error) => {
            tracing::warn!(
                task_id = %facts.task_id,
                error = %error,
                "Failed to mark task {} finalizing: {error}",
                facts.task_id,
            );
        }
    }
}

/// The text of the envelope of a task error.
fn error_envelope_text(error: TaskError) -> String {
    // The codec's encoder writes each float of `data` as Python's
    // `json.dumps` does.
    crate::core::codec::task_result_to_json_string(&TaskResult::<serde_json::Value>::Err(error))
        .expect("a task error holds only JSON values, so its envelope encodes")
}

/// The envelope of a task error.
fn error_envelope(error: TaskError) -> RunEnd {
    RunEnd::Result(ResultEnvelopeText::new(error_envelope_text(error)))
}

/// The end of a run of task `task_name` whose stored options the worker
/// cannot use: no task code runs, and the task fails with
/// `WORKER_SERIALIZATION_ERROR`. The message is the reason. `data` holds
/// `task_name` and the stored `field` that the worker cannot use, and for
/// `timeout_ms` and `cancel_grace_ms` the bounds `min_ms` and `max_ms`, in
/// this order (Python `_stored_timeout_refusal_response`). Pure.
pub(super) fn refusal_end(task_name: &str, refusal: &StoredOptionsRefusal) -> RunEnd {
    let (reason, data) = match refusal {
        StoredOptionsRefusal::OptionsUnreadable(reason) => (
            reason,
            serde_json::json!({ "task_name": task_name, "field": "task_options" }),
        ),
        StoredOptionsRefusal::TimeoutValueInvalid(reason) => (
            reason,
            serde_json::json!({
                "task_name": task_name,
                "field": "timeout_ms",
                "min_ms": MIN_TASK_TIMEOUT_MS,
                "max_ms": MAX_TASK_TIMEOUT_MS,
            }),
        ),
        StoredOptionsRefusal::CancelGraceInvalid(reason) => (
            reason,
            serde_json::json!({
                "task_name": task_name,
                "field": "cancel_grace_ms",
                "min_ms": MIN_CANCEL_GRACE_MS,
                "max_ms": MAX_CANCEL_GRACE_MS,
            }),
        ),
    };
    let mut error = TaskError::built_in(OperationalCode::WorkerSerializationError, reason.as_str());
    error.data = Some(JsonText::of_engine_value(&data));
    error_envelope(error)
}

/// A run ready for its body, or the end of a run that cannot start one.
pub(super) enum Prepared {
    Body {
        task: Box<RegisteredTask>,
        input: Vec<u8>,
    },
    Ended(RunEnd),
}

/// Resolve the task and read its input. An unknown task is
/// `WORKER_RESOLUTION_ERROR`; an input the core's read rule refuses is
/// `WORKER_SERIALIZATION_ERROR`.
pub(super) fn prepare(app: &ChildApp, task_name: &str, input: &TaskInputText) -> Prepared {
    let task = match app.registry.get(task_name) {
        Ok(task) => task.clone(),
        Err(error) => {
            return Prepared::Ended(error_envelope(TaskError::built_in(
                OperationalCode::WorkerResolutionError,
                format!("task '{task_name}' is not registered in this binary: {error}"),
            )))
        }
    };
    match build_task_input(
        input.as_str(),
        task.accepts_workflow_context(),
        &app.registry,
    ) {
        Ok(input) => Prepared::Body {
            task: Box::new(task),
            input,
        },
        Err(error) => Prepared::Ended(error_envelope(error)),
    }
}

/// Whether `bytes` of text are above `bound_bytes`.
fn exceeds_bound(bytes: usize, bound_bytes: u64) -> bool {
    u64::try_from(bytes).unwrap_or(u64::MAX) > bound_bytes
}

/// The end of a run whose result is above the bound of a result:
/// `WORKER_SERIALIZATION_ERROR`, with the text of
/// [`result_over_bound_envelope_text`]: the message of
/// [`result_over_bound_message`], and `data` with the `task_name`,
/// `result_bytes_above` ([`MAX_RESULT_VALUE_BYTES`], the bound of this host,
/// a lower bound of the size of the result, not its size) and what was
/// refused (`refused`). Nothing that a client gives changes the text or the
/// number. Pure.
///
/// [`MAX_RESULT_VALUE_BYTES`]: crate::core::task::MAX_RESULT_VALUE_BYTES
/// [`result_over_bound_message`]: crate::core::task::result_over_bound_message
fn result_over_bound_end(task_name: &str, refused: &RefusedOutcome) -> RunEnd {
    RunEnd::Result(ResultEnvelopeText::new(result_over_bound_envelope_text(
        task_name, refused,
    )))
}

/// The end of a body's ok value: the envelope in blocks. A value above
/// [`MAX_RESULT_VALUE_BYTES`] is the over-bound error for a value, refused by
/// its length before a byte is read; a value that is not JSON is
/// `WORKER_SERIALIZATION_ERROR`.
///
/// [`MAX_RESULT_VALUE_BYTES`]: crate::core::task::MAX_RESULT_VALUE_BYTES
fn ok_value_end(task_name: &str, output: ResultBlocks) -> RunEnd {
    if output.is_above_the_result_bound() {
        return result_over_bound_end(task_name, &RefusedOutcome::Value);
    }
    match output.check_json() {
        Ok(()) => RunEnd::Result(ResultEnvelopeText::held(Arc::new(OkEnvelopeBlocks::of(
            output,
        )))),
        Err(error) => error_end(
            task_name,
            TaskError::built_in(
                OperationalCode::WorkerSerializationError,
                format!("failed to parse task result JSON: {error}"),
            ),
        ),
    }
}

/// The end of a body's task error: its envelope, under the bound of a frame
/// body ([`error_end_under`]).
fn error_end(task_name: &str, error: TaskError) -> RunEnd {
    error_end_under(task_name, error, MAX_BODY_BYTES)
}

/// The end of a body's task error: its envelope. An envelope above
/// `bound_bytes` is the over-bound error for an error, which keeps the code of
/// `error` in its data (`refused_error_code`). The retry rule reads the stored
/// code, which is the over-bound code, so the run is not retried for the code
/// of `error`. Writes the whole envelope text before it checks its length.
pub(super) fn error_end_under(task_name: &str, error: TaskError, bound_bytes: u64) -> RunEnd {
    let code = error.error_code.to_string();
    let end = error_envelope(error);
    match &end {
        RunEnd::Result(envelope) if exceeds_bound(envelope.byte_len(), bound_bytes) => {
            result_over_bound_end(task_name, &RefusedOutcome::Error { code })
        }
        RunEnd::Result(_) | RunEnd::StoppedBeforeRunning(_) | RunEnd::WorkerFailure(_) => end,
    }
}

/// The end of a body's result of task `task_name`: the envelope. An ok value
/// that is not JSON is `WORKER_SERIALIZATION_ERROR` (the child checks its own
/// result before it sends it). An ok value above [`MAX_RESULT_VALUE_BYTES`]
/// (checked by its length before it is read) and a result that the body ended
/// at the bound of its blocks ([`RawTaskResult::OverBound`]) are the
/// over-bound error for a value ([`result_over_bound_end`]); an error
/// envelope above the frame body bound is the over-bound error for an error
/// ([`error_end`]). `task_name` is from here. An ok value is not copied: the
/// envelope holds the blocks that the body returned. An ok envelope is never
/// above the frame body bound: its value is at most
/// [`MAX_RESULT_VALUE_BYTES`].
///
/// [`MAX_RESULT_VALUE_BYTES`]: crate::core::task::MAX_RESULT_VALUE_BYTES
pub(super) fn result_end(task_name: &str, result: RawTaskResult) -> RunEnd {
    match result {
        RawTaskResult::Ok(blocks) => ok_value_end(task_name, blocks),
        RawTaskResult::OverBound(_over) => result_over_bound_end(task_name, &RefusedOutcome::Value),
        RawTaskResult::Err(error) => error_end(task_name, error),
    }
}

/// The body of blocking task `task_name` (defined in `module`) on the
/// calling thread, inside `span` (the span of the run's body scope), with
/// `attempt` as the attempt facts, `cancel` as the cancel signal of the
/// thread and `latch` as the latch of its end path while the body runs
/// ([`in_blocking_run`]): the body reads `run_cancel_state` and
/// `run_cancel_signal` there. A panic is
/// `UNHANDLED_EXCEPTION` with its record ([`panic_error`]).
pub(super) fn run_blocking_body(
    task: &Arc<dyn crate::core::task::fn_trait::BlockingTaskFn>,
    input: &[u8],
    task_name: &str,
    module: TaskModule,
    span: &tracing::Span,
    attempt: TaskAttempt,
    cancel: RunCancelSignal,
    latch: BlockingLatch,
) -> RawTaskResult {
    let body = || {
        in_blocking_run(attempt, cancel, latch, || {
            as_blocking_body(|| task.execute(input))
        })
    };
    match span.in_scope(|| catch_body_panic(body)) {
        Ok(result) => result,
        Err(record) => RawTaskResult::Err(panic_error(task_name, module, record)),
    }
}

/// The async body of `task` on `input`, polled inside `span` (the span of
/// the run's body scope). A panic is caught in the poll that panicked
/// ([`CatchPanic`]); the caller maps it.
pub(super) fn async_body_in(
    task: Arc<dyn crate::core::task::fn_trait::AsyncTaskFn>,
    input: Vec<u8>,
    span: tracing::Span,
) -> CatchPanic<Instrumented<impl Future<Output = RawTaskResult> + Send>> {
    CatchPanic::new(async move { task.execute(&input).await }.instrument(span))
}

/// The end of a task whose kind does not fit the seat it reached: an async
/// body on a thread seat, or a blocking body on an async seat. The claim
/// returns such a row before dispatch; here it is a worker failure.
pub(super) fn kind_mismatch_end(task_name: &str, seat: &str) -> RunEnd {
    RunEnd::WorkerFailure(FailureDetail::cut(&format!(
        "task '{task_name}' does not fit a {seat} seat"
    )))
}
