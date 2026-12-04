//! The points of the end of an attempt: the end reached the worker, and its
//! write returned.
//!
//! | Point | Event | Metrics |
//! |---|---|---|
//! | [`WorkerTelemetry::attempt_ended`], a task that reached no child | `ClaimReleased` | `horsies.task.claims.released` |
//! | [`WorkerTelemetry::attempt_ended`], a stop before RUNNING | `AttemptNotStarted` | `horsies.task.starts.refused` |
//! | [`WorkerTelemetry::attempt_ended`], a run | `AttemptEnded` | `horsies.task.attempts`, `horsies.task.attempts.end_not_known`, `horsies.task.run.duration` |
//! | [`WorkerTelemetry::attempt_recorded`] | `AttemptRecorded` | `horsies.task.record.duration`, `horsies.task.retries` |
//! | [`WorkerTelemetry::finalize_retried`] | none | `horsies.finalize.retries` |
//! | [`WorkerTelemetry::held_ends_changed`] | none | `horsies.finalize.held_ends`, `horsies.finalize.held_bytes` |
//! | [`WorkerTelemetry::end_not_held`] | none | `horsies.finalize.unheld_ends` |
//! | [`WorkerTelemetry::end_write_span_ended`] | none | `horsies.finalize.span_ended` |
//! | [`WorkerTelemetry::finalize_queue_full`] | none | `horsies.finalize.queue_full` |
//! | [`WorkerTelemetry::unstarted_released`] | none | `horsies.finalize.unstarted_released` |
//!
//! A run whose task an operator cancelled counts with the outcome
//! `CANCELLED` and the code `TASK_CANCELLED`, whether its child reported the
//! end or the worker killed or lost the child after the cancel. A run that
//! the worker stopped because its claim was lost gives its `AttemptEnded`
//! and no attempt metric: this worker records no outcome for it.

use chrono::Utc;
use tokio::time::Instant;

use super::{TelemetryOn, WorkerTelemetry};
use crate::broker::claims::UnstartedReleased;
use crate::core::config::ByteSize;
use crate::core::task::error::{error_code_label, OperationalCode, OutcomeCode, TaskErrorCode};
use crate::events::{
    self, AttemptEnded, AttemptErrorCode, AttemptNotStarted, AttemptRecord, AttemptRecorded,
    AttemptStart, ChildResult, LostClaimEnd, OperatorCancelEnd, RetryCount, WorkerDecision,
    WorkerIdText, WorkflowPlace,
};
use crate::telemetry::declared::ErrorCodeValue;
use crate::telemetry::labels::ReleaseReason;
use crate::worker::executor::protocol::{ProcessId, StopReason};
use crate::worker::executor::slots::outcome::{EndView, ResultRead, WriteStage};
use crate::worker::executor::slots::{
    CancelledEnd, ChildPlacement, ClaimedTask, LoopKillCode, Placed, Settlement, TaskOrigin,
    TerminalState, TimeoutSeen, WrittenEnd,
};
use crate::TaskAttemptOutcome;

/// What the end point noted for the record point of the same attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndNoted {
    /// The record point records nothing: telemetry is off, or the task
    /// reached no child.
    NothingToRecord,
    /// The end reached the worker at `seen`. A retry that the write of the
    /// end schedules counts under `error_code`, the label of the code that
    /// ended the attempt.
    Seen {
        seen: Instant,
        error_code: ErrorCodeValue,
    },
}

/// How a run that reached a child ended.
#[derive(Debug, Clone, Copy)]
enum RanEnd<'a> {
    /// The child reported a result envelope, and the start `start` of the
    /// attempt.
    Result {
        read: &'a ResultRead,
        start: AttemptStart,
    },
    /// The worker code of the child failed; the child reported the start
    /// `start`.
    WorkerFailure { start: AttemptStart },
    /// A shared child ended the run at its deadline and reported it, with
    /// the start `start`: the span of the child covers the attempt.
    TimedOutInChild { start: AttemptStart },
    /// An operator cancelled the task, and the child reported how the run
    /// ended, with the start `start`: the span of the child covers the
    /// attempt.
    CancelledInChild {
        end: OperatorCancelEnd,
        start: AttemptStart,
    },
    /// The worker ended the attempt for `reason` with no result frame of
    /// the child: a kill or a lost child. The handler child makes its span.
    Decided { reason: WorkerDecision },
    /// The child was killed and its exit was not seen.
    NotKnown(ProcessId),
    /// The claim was lost while the run held it, and the worker stopped the
    /// run.
    ClaimLost(LostClaimEnd),
}

/// What an end is, for its point.
enum EndKind<'a> {
    /// The task reached no child.
    NotDispatched(crate::worker::executor::slots::NotRunCause),
    /// The child stopped before it set the row RUNNING.
    NotStarted(StopReason),
    /// The task ran on a child.
    Ran(RanEnd<'a>),
}

/// The decision of the worker that a blocked loop made.
fn loop_decision(code: LoopKillCode) -> WorkerDecision {
    match code {
        LoopKillCode::TaskBlockedLoop => WorkerDecision::TaskBlockedLoop,
        LoopKillCode::NeighbourBlockedLoop => WorkerDecision::NeighbourBlockedLoop,
    }
}

fn kind_of(end: EndView<'_>) -> EndKind<'_> {
    match end {
        EndView::NotDispatched(cause) => EndKind::NotDispatched(cause),
        EndView::StoppedBeforeRunning(reason) => EndKind::NotStarted(reason),
        EndView::Result { read, start } => EndKind::Ran(RanEnd::Result { read, start }),
        EndView::WorkerFailure { start } => EndKind::Ran(RanEnd::WorkerFailure { start }),
        EndView::TimedOut {
            seen: TimeoutSeen::ReportedByChild { start },
        } => EndKind::Ran(RanEnd::TimedOutInChild { start }),
        EndView::TimedOut {
            seen: TimeoutSeen::AtKill,
        } => EndKind::Ran(RanEnd::Decided {
            reason: WorkerDecision::TimedOut,
        }),
        EndView::KilledForLoop(code) => EndKind::Ran(RanEnd::Decided {
            reason: loop_decision(code),
        }),
        EndView::Crashed => EndKind::Ran(RanEnd::Decided {
            reason: WorkerDecision::ChildLost,
        }),
        EndView::EndUnknown { pid } => EndKind::Ran(RanEnd::NotKnown(pid)),
        EndView::Cancelled(CancelledEnd::ReportedByChild { end, start }) => {
            EndKind::Ran(RanEnd::CancelledInChild { end, start })
        }
        EndView::Cancelled(CancelledEnd::ChildKilled) => EndKind::Ran(RanEnd::Decided {
            reason: WorkerDecision::KilledAfterCancel,
        }),
        EndView::Cancelled(CancelledEnd::ChildLost) => EndKind::Ran(RanEnd::Decided {
            reason: WorkerDecision::LostAfterCancel,
        }),
        EndView::ClaimLost(end) => EndKind::Ran(RanEnd::ClaimLost(end)),
    }
}

/// The code of a built-in failure.
fn built_in(code: OperationalCode) -> TaskErrorCode {
    TaskErrorCode::BuiltIn(code.into())
}

/// What the worker knows of the workflow node of a task of `task_origin`. The
/// claim reads whether a node links the task; the start write of the child
/// reads the node, and only a reported end could carry it. Pure.
fn workflow_place(task_origin: TaskOrigin) -> WorkflowPlace {
    match task_origin {
        TaskOrigin::Plain => WorkflowPlace::NotInWorkflow,
        TaskOrigin::GraphNode => WorkflowPlace::WorkflowNotKnown,
    }
}

/// How the run of `task` on the child of `placed` ended, as the event
/// holds it. This decides which `AttemptEnded` asks the handler child for
/// a worker-made span: only an end with no result frame of the child (a
/// kill or a lost child), whose child exported no attempt span, is
/// `DecidedByWorker`, with the facts of that span: the code, the stored
/// carrier, the placement time, the child kind, the worker id `worker_id`
/// and the workflow place. A timeout that a shared child reported is
/// `ReportedByChild` with `ChildResult::TimedOut`: the span of the child
/// is the span of the attempt, with the timeout. Pure.
fn event_end(
    ran: RanEnd<'_>,
    task: &ClaimedTask,
    placed: &Placed,
    worker_id: &WorkerIdText,
) -> events::AttemptEnd {
    match ran {
        RanEnd::Result { read, start } => events::AttemptEnd::ReportedByChild {
            result: child_result(read),
            start,
        },
        RanEnd::WorkerFailure { start } => events::AttemptEnd::ReportedByChild {
            result: ChildResult::WorkerFailure,
            start,
        },
        RanEnd::TimedOutInChild { start } => events::AttemptEnd::ReportedByChild {
            result: ChildResult::TimedOut,
            start,
        },
        RanEnd::CancelledInChild { end, start } => events::AttemptEnd::ReportedByChild {
            result: ChildResult::Cancelled { end },
            start,
        },
        RanEnd::Decided { reason } => events::AttemptEnd::DecidedByWorker {
            reason,
            error_code: reason.error_code(),
            trace: task.trace.clone(),
            placed_at: placed.wall,
            child_execution: placed.child_execution,
            worker_id: worker_id.clone(),
            workflow: workflow_place(task.task_origin),
        },
        RanEnd::NotKnown(child_pid) => events::AttemptEnd::NotKnown { child_pid },
        RanEnd::ClaimLost(end) => events::AttemptEnd::ClaimLost { end },
    }
}

fn child_result(read: &ResultRead) -> ChildResult {
    match read {
        ResultRead::Value => ChildResult::Completed,
        ResultRead::TaskError(code) => ChildResult::Failed {
            error_code: AttemptErrorCode::from(code),
        },
        ResultRead::Unreadable => ChildResult::Failed {
            error_code: AttemptErrorCode::BuiltIn {
                code: OperationalCode::WorkerSerializationError.into(),
            },
        },
    }
}

/// The outcome of a run and the `error_code` label of its code.
enum RanOutcome {
    Known(TaskAttemptOutcome, ErrorCodeValue),
    /// The exit of the child was not seen: recovery decides the row.
    NotKnown,
    /// The claim was lost: recovery or the later claim records the outcome,
    /// and this worker counts none.
    NotRecordedHere,
}

/// What a settlement recorded, as the event holds it.
///
/// Errors: the retry count of a scheduled retry when it is not 1 or more:
/// the write of a retry adds 1 to a count of 0 or more.
fn record_of(settled: Settlement) -> Result<AttemptRecord, i32> {
    Ok(match settled {
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)) => {
            AttemptRecord::Completed
        }
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed)) => AttemptRecord::Failed,
        Settlement::Written(WrittenEnd::RetryScheduled {
            retry_count,
            next_retry_at,
        }) => AttemptRecord::RetryScheduled {
            retry_count: u32::try_from(retry_count)
                .ok()
                .and_then(|count| RetryCount::try_from(count).ok())
                .ok_or(retry_count)?,
            next_retry_at,
        },
        Settlement::Written(WrittenEnd::ClaimReleased) => AttemptRecord::ClaimReleased,
        Settlement::NothingOwed => AttemptRecord::NothingOwed,
        Settlement::NotHeld => AttemptRecord::NotHeld,
        Settlement::RecordedByCancel => AttemptRecord::RecordedByCancel,
        Settlement::LeftToRecovery => AttemptRecord::LeftToRecovery,
        Settlement::EndWriteSpanEnded(last_send) => AttemptRecord::EndWriteSpanEnded { last_send },
        Settlement::WriteFailed => AttemptRecord::WriteFailed,
    })
}

impl WorkerTelemetry {
    /// The end of `task` reached the worker. A task that reached no child
    /// gives `ClaimReleased`; a stop before RUNNING gives
    /// `AttemptNotStarted`; a run gives `AttemptEnded` and its metrics, with
    /// the run time from `placement`. Returns what the record point of the
    /// same attempt needs.
    pub(crate) fn attempt_ended(
        &self,
        task: &ClaimedTask,
        placement: &ChildPlacement,
        end: EndView<'_>,
    ) -> EndNoted {
        match self {
            Self::Off => EndNoted::NothingToRecord,
            Self::On(on) => on.ended(task, placement, end),
        }
    }

    /// The write of the end of `task` returned `settled`: one
    /// `AttemptRecorded` and its metrics, after an end that `noted` saw.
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

    /// A finalize write of `stage` failed with an error that may clear, and
    /// is sent again.
    pub(crate) fn finalize_retried(&self, stage: WriteStage) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.finalize_retries.add((stage,), 1);
            }
        }
    }

    /// The worker now holds `count` ends, with `held` bytes of results.
    pub(crate) fn held_ends_changed(&self, count: usize, held: ByteSize) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                // A gauge holds an `f64`: exact up to 2^53, above every held
                // results budget and every seat count.
                let _count = on.metrics.finalize_held_ends.set((), count as f64);
                let _bytes = on
                    .metrics
                    .finalize_held_bytes
                    .set((), held.size_bytes() as f64);
            }
        }
    }

    /// An end was not held: it gets one send.
    pub(crate) fn end_not_held(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.finalize_unheld_ends.add((), 1);
            }
        }
    }

    /// The finalize batcher refused a plain-success row because its queue
    /// held its bound: the row was not sent.
    pub(crate) fn finalize_queue_full(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.finalize_queue_full.add((), 1);
            }
        }
    }

    /// The end-write span of an end ended before a send applied.
    pub(crate) fn end_write_span_ended(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.finalize_span_ended.add((), 1);
            }
        }
    }

    /// The row of an attempt whose child ran no task code went back to the
    /// queue from the state `released`.
    pub(crate) fn unstarted_released(&self, released: UnstartedReleased) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.finalize_unstarted_released.add((released,), 1);
            }
        }
    }
}

impl TelemetryOn {
    /// The `error_code` label of `code` of task `task_name`.
    fn code_label(&self, task_name: &str, code: &TaskErrorCode) -> ErrorCodeValue {
        self.registry
            .labels()
            .error_codes
            .value_of(error_code_label(self.codes.of(task_name), code))
    }

    fn ended(&self, task: &ClaimedTask, placement: &ChildPlacement, end: EndView<'_>) -> EndNoted {
        let seen = Instant::now();
        match kind_of(end) {
            EndKind::NotDispatched(cause) => {
                self.released(
                    task.task_id,
                    &task.task_name,
                    &task.queue_name,
                    ReleaseReason::from(cause),
                );
                EndNoted::NothingToRecord
            }
            EndKind::NotStarted(reason) => {
                self.not_started(task, reason);
                let error_code = self.not_started_code(&task.task_name, reason);
                self.count_charged_stop(task, reason, error_code);
                EndNoted::Seen { seen, error_code }
            }
            EndKind::Ran(ran) => match placement {
                ChildPlacement::Placed(placed) => self.ran(task, placed, ran, seen),
                ChildPlacement::NotPlaced => {
                    // A child sent this end, so it took the task: the
                    // placement of a task is told before its end.
                    tracing::error!(
                        task_id = %task.task_id,
                        attempt = task.retry.attempt().get(),
                        "the end of task {} came from a child with no placement; its end is \
                         not recorded",
                        task.task_id,
                    );
                    EndNoted::NothingToRecord
                }
            },
        }
    }

    /// The `error_code` label of a stop before RUNNING: `START_REFUSED` for a
    /// start refused for good, whose write charges the attempt (a retry it
    /// schedules counts under that code); no code for every other stop.
    fn not_started_code(&self, task_name: &str, reason: StopReason) -> ErrorCodeValue {
        match reason {
            StopReason::StartRefused => {
                self.code_label(task_name, &built_in(OperationalCode::StartRefused))
            }
            StopReason::ClaimLost
            | StopReason::OwnershipUnconfirmed
            | StopReason::WorkflowStopped
            | StopReason::TaskExpired
            | StopReason::NodeNotLinked
            | StopReason::OrphanCancelled => ErrorCodeValue::NO_ERROR_CODE,
        }
    }

    /// A start refused for good is charged as a failed attempt: one count of
    /// `horsies.task.attempts` with the outcome `FAILED` and `error_code`
    /// (`START_REFUSED`). No run duration is observed: no body ran. Every
    /// other stop before RUNNING charges no attempt and counts nothing here.
    fn count_charged_stop(
        &self,
        task: &ClaimedTask,
        reason: StopReason,
        error_code: ErrorCodeValue,
    ) {
        match reason {
            StopReason::StartRefused => {
                let _counted = self.metrics.attempts.add(
                    (
                        self.task_label(&task.task_name),
                        self.queue_label(&task.queue_name),
                        task.execution,
                        TaskAttemptOutcome::Failed,
                        error_code,
                    ),
                    1,
                );
            }
            StopReason::ClaimLost
            | StopReason::OwnershipUnconfirmed
            | StopReason::WorkflowStopped
            | StopReason::TaskExpired
            | StopReason::NodeNotLinked
            | StopReason::OrphanCancelled => {}
        }
    }

    fn not_started(&self, task: &ClaimedTask, reason: StopReason) {
        let _recorded = self.metrics.starts_refused.add((reason,), 1);
        let _emitted = self.emit(|| AttemptNotStarted {
            at: Utc::now(),
            task_id: task.task_id,
            task_name: events::TaskName::cut(&task.task_name),
            queue: events::QueueName::cut(&task.queue_name),
            attempt: task.retry.attempt(),
            reason,
        });
    }

    /// The outcome of `ran` and the label of its code.
    fn outcome_of(&self, task_name: &str, ran: RanEnd<'_>) -> RanOutcome {
        let failed = |code: &TaskErrorCode| {
            RanOutcome::Known(TaskAttemptOutcome::Failed, self.code_label(task_name, code))
        };
        let cancelled = || {
            RanOutcome::Known(
                TaskAttemptOutcome::Cancelled,
                self.code_label(
                    task_name,
                    &TaskErrorCode::BuiltIn(OutcomeCode::TaskCancelled.into()),
                ),
            )
        };
        match ran {
            RanEnd::Result {
                read: ResultRead::Value,
                ..
            } => RanOutcome::Known(TaskAttemptOutcome::Completed, ErrorCodeValue::NO_ERROR_CODE),
            RanEnd::Result {
                read: ResultRead::TaskError(code),
                ..
            } => failed(code),
            RanEnd::Result {
                read: ResultRead::Unreadable,
                ..
            } => failed(&built_in(OperationalCode::WorkerSerializationError)),
            RanEnd::WorkerFailure { .. } => RanOutcome::Known(
                TaskAttemptOutcome::WorkerFailure,
                self.code_label(task_name, &built_in(OperationalCode::DatabaseError)),
            ),
            RanEnd::TimedOutInChild { .. } => {
                failed(&TaskErrorCode::BuiltIn(OutcomeCode::TaskTimeout.into()))
            }
            RanEnd::CancelledInChild { .. } => cancelled(),
            RanEnd::Decided { reason } => match reason {
                WorkerDecision::TimedOut
                | WorkerDecision::TaskBlockedLoop
                | WorkerDecision::NeighbourBlockedLoop
                | WorkerDecision::ChildLost => failed(&TaskErrorCode::BuiltIn(reason.error_code())),
                WorkerDecision::KilledAfterCancel | WorkerDecision::LostAfterCancel => cancelled(),
            },
            RanEnd::NotKnown(_) => RanOutcome::NotKnown,
            RanEnd::ClaimLost(_) => RanOutcome::NotRecordedHere,
        }
    }

    fn ran(&self, task: &ClaimedTask, placed: &Placed, ran: RanEnd<'_>, seen: Instant) -> EndNoted {
        let run_duration = seen.saturating_duration_since(placed.at);
        let task_label = self.task_label(&task.task_name);
        let queue_label = self.queue_label(&task.queue_name);
        let error_code = match self.outcome_of(&task.task_name, ran) {
            RanOutcome::Known(outcome, error_code) => {
                let _counted = self.metrics.attempts.add(
                    (task_label, queue_label, task.execution, outcome, error_code),
                    1,
                );
                let _observed = self.metrics.run_duration.observe(
                    (task_label, queue_label, task.execution, outcome),
                    run_duration,
                );
                error_code
            }
            RanOutcome::NotKnown => {
                let _counted = self
                    .metrics
                    .end_not_known
                    .add((task_label, queue_label, task.execution), 1);
                ErrorCodeValue::NO_ERROR_CODE
            }
            RanOutcome::NotRecordedHere => ErrorCodeValue::NO_ERROR_CODE,
        };
        let _emitted = self.emit(|| AttemptEnded {
            at: Utc::now(),
            task_id: task.task_id,
            task_name: events::TaskName::cut(&task.task_name),
            queue: events::QueueName::cut(&task.queue_name),
            execution: task.execution,
            attempt: task.retry.attempt(),
            end: event_end(ran, task, placed, &self.worker_id),
            run_duration,
        });
        EndNoted::Seen { seen, error_code }
    }

    fn recorded(
        &self,
        task: &ClaimedTask,
        seen: Instant,
        error_code: ErrorCodeValue,
        settled: Settlement,
    ) {
        let record_duration = Instant::now().saturating_duration_since(seen);
        let _observed = self
            .metrics
            .record_duration
            .observe((task.execution,), record_duration);
        match settled {
            Settlement::Written(WrittenEnd::RetryScheduled { .. }) => {
                let _counted = self.metrics.retries.add(
                    (
                        self.task_label(&task.task_name),
                        self.queue_label(&task.queue_name),
                        error_code,
                    ),
                    1,
                );
            }
            Settlement::Written(WrittenEnd::Terminal(_) | WrittenEnd::ClaimReleased)
            | Settlement::NothingOwed
            | Settlement::NotHeld
            | Settlement::RecordedByCancel
            | Settlement::LeftToRecovery
            | Settlement::EndWriteSpanEnded(_)
            | Settlement::WriteFailed => {}
        }
        let record = match record_of(settled) {
            Ok(record) => record,
            Err(retry_count) => {
                tracing::error!(
                    task_id = %task.task_id,
                    attempt = task.retry.attempt().get(),
                    retry_count,
                    "the retry of task {} has retry count {retry_count}, not 1 or more; its \
                     AttemptRecorded is not emitted",
                    task.task_id,
                );
                return;
            }
        };
        let _emitted = self.emit(|| AttemptRecorded {
            at: Utc::now(),
            task_id: task.task_id,
            task_name: events::TaskName::cut(&task.task_name),
            queue: events::QueueName::cut(&task.queue_name),
            attempt: task.retry.attempt(),
            record,
            record_duration,
        });
    }
}
