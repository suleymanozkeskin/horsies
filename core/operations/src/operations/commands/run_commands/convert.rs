//! The conversion of the errors and outcomes of the run commands into
//! [`Failure`]s.
//!
//! The errors that a command can end with: [`CommandError`],
//! [`CancelTaskRunError`], [`EndRequestError`]. Each variant maps once. The
//! error that names a run is wrapped in [`OnRun`], because a record that the
//! sweep may have deleted answers with the run to reconcile by.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::record_lost_to_retention;
use crate::operations::reads::task_absent_failure;
use crate::operations::sends::signals::convert::send_failure;
use crate::operations::CallSite;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, CurrentQuarantine, DefectCause, Failure, NameKind, NamedTarget,
    RefusalKind, RegisteredName, RunId, RunStateCode, StoredWhat, TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::task_run_cancel::{CancelTaskRunError, CancelTaskRunOutcome};
use perennial_core_store::broker::terminalization::TerminalizationError;
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowReadError};
use perennial_core_store::workflow_engine::lifecycle::{CommandError, CommandRefusal};
use perennial_core_store::workflow_engine::signals::{
    EndRequestError, EndRequestRefusal, SignalRefusal,
};

/// An error of a command on the run `run`.
#[derive(Debug)]
pub struct OnRun<E> {
    pub error: E,
    pub run: RunId,
}

/// The defect of a value that its type admits and the broker refused.
fn typed_value_refused() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::TypedValueRefusedByBroker,
        },
        CoreComponent::Conversion,
    )
}

/// The refusal of a command id that names another command.
fn command_id_reused() -> Failure {
    Failure::refused(
        RefusalKind::CommandIdReused,
        "the command id was used for another command",
    )
}

/// The defect of a stored row that does not read back.
fn row_shape_corrupt() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

/// The refusal of a run that is absent, by the reason of its absence. Pure.
pub fn absence_failure(reason: WorkflowAbsenceReason) -> Failure {
    let (kind, detail) = match reason {
        WorkflowAbsenceReason::RunNotFound => (RefusalKind::RunNotFound, "the run does not exist"),
        WorkflowAbsenceReason::RunDroppedByRetention => (
            RefusalKind::RunDroppedByRetention,
            "retention dropped the run",
        ),
        WorkflowAbsenceReason::RunDroppedOutsideRetention => (
            RefusalKind::RunDroppedOutsideRetention,
            "something other than retention dropped the partition of the run",
        ),
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => (
            RefusalKind::RunNotFoundMayStillCommit,
            "the run does not exist yet and its id range is open",
        ),
    };
    Failure::refused(kind, detail)
}

/// The failure of the read that finds a workflow run by its id. The read
/// takes no page, name, key or codec, so only its broker errors can occur.
pub(crate) fn locate_failure(error: WorkflowReadError, site: &CallSite) -> Failure {
    match error {
        WorkflowReadError::Broker(broker) => broker.failure(site),
        WorkflowReadError::Page(_)
        | WorkflowReadError::InvalidWorkflowName { .. }
        | WorkflowReadError::InvalidKey { .. }
        | WorkflowReadError::Codec(_) => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::HistoryReadContract,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The refusal of a command that names a run of a durable function, for a run
/// of the graph `found`; `command` is the command in words. Pure.
fn graph_run_failure(found: RegisteredName, command: &str) -> Failure {
    let detail = format!(
        "the run is a run of the graph {}; {command} takes a run of a durable function",
        found.as_str()
    );
    Failure::refused(
        RefusalKind::RunOfAnotherDefinition {
            found: NamedTarget {
                kind: NameKind::Workflow,
                name: found,
            },
        },
        &detail,
    )
}

/// The refusal that the state of a workflow run gives to a command.
fn refusal_failure(refusal: CommandRefusal, run: RunId) -> Failure {
    let detail = format!("{refusal:?}");
    match refusal {
        CommandRefusal::NotAllowedInState { state } => Failure::refused(
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Workflow(state.state_code()),
            },
            &detail,
        ),
        CommandRefusal::RunAlreadyEnded { state, ended_at } => match state.end_kind() {
            Some(end) => Failure::refused(RefusalKind::RunAlreadyEnded { end, ended_at }, &detail),
            None => row_shape_corrupt(),
        },
        CommandRefusal::NotQuarantined { .. } => {
            Failure::refused(RefusalKind::NotQuarantined, &detail)
        }
        CommandRefusal::QuarantineNotCurrent { current } => Failure::refused(
            RefusalKind::QuarantineNotCurrent {
                current: CurrentQuarantine::Quarantine(current),
            },
            &detail,
        ),
        CommandRefusal::CommandOnOwnRun => Failure::refused(RefusalKind::CommandOnOwnRun, &detail),
        CommandRefusal::RequestRecordLostToRetention { .. } => {
            record_lost_to_retention(Some(run), &detail)
        }
        CommandRefusal::RunOfAnotherDefinition { found } => {
            graph_run_failure(found, "a version move")
        }
        CommandRefusal::VersionNotRegistered { .. } => Failure::refused(
            RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
            &detail,
        ),
        CommandRefusal::VersionMoveChangesRunLimit { .. } => {
            Failure::refused(RefusalKind::VersionMoveChangesRunLimit, &detail)
        }
        CommandRefusal::VersionMoveDropsBufferedSignal { signal, .. } => {
            match RegisteredName::new(signal) {
                Ok(signal) => Failure::refused(
                    RefusalKind::VersionMoveDropsBufferedSignal { signal },
                    &detail,
                ),
                Err(_) => row_shape_corrupt(),
            }
        }
    }
}

impl RefusalOf for OnRun<CommandError> {
    fn failure(self, site: &CallSite) -> Failure {
        let OnRun { error, run } = self;
        match error {
            CommandError::Refused(refusal) => refusal_failure(refusal, run),
            CommandError::Absent(reason) => absence_failure(reason),
            CommandError::Invalid(_) => typed_value_refused(),
            CommandError::CommandIdReused { .. } => command_id_reused(),
            CommandError::OutcomeUnknown { source, .. } => source.failure(site),
            CommandError::Broker(broker) => broker.failure(site),
        }
    }
}

/// The failure of an end that a cancel wrote: only its broker errors are
/// failures of a call; every other variant is a broken contract of the end.
fn terminalization_failure(error: TerminalizationError, site: &CallSite) -> Failure {
    match error {
        TerminalizationError::Broker(broker) => broker.failure(site),
        TerminalizationError::BatchTooLarge { .. }
        | TerminalizationError::DuplicateTaskRunId { .. }
        | TerminalizationError::MissingFence { .. }
        | TerminalizationError::FenceTaskRunIdMismatch { .. }
        | TerminalizationError::MissingSeatEnd { .. }
        | TerminalizationError::ExitFacts { .. }
        | TerminalizationError::InvalidErrorCode { .. }
        | TerminalizationError::RetryDelayOverflow { .. }
        | TerminalizationError::SuspectCountOutOfRange { .. }
        | TerminalizationError::ValueCodec { .. }
        | TerminalizationError::Decode { .. } => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::TerminalizationContract,
            },
            CoreComponent::Conversion,
        ),
    }
}

impl RefusalOf for OnRun<CancelTaskRunError> {
    fn failure(self, site: &CallSite) -> Failure {
        match self.error {
            CancelTaskRunError::Invalid(_) => typed_value_refused(),
            CancelTaskRunError::Terminalization(error) => terminalization_failure(error, site),
            CancelTaskRunError::OutcomeUnknown { source, .. } => source.failure(site),
            CancelTaskRunError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for OnRun<EndRequestError> {
    fn failure(self, site: &CallSite) -> Failure {
        let OnRun { error, run } = self;
        match error {
            EndRequestError::Refused(refusal) => end_refusal_failure(refusal, run),
            EndRequestError::Absent(reason) => absence_failure(reason),
            EndRequestError::Invalid(_) => typed_value_refused(),
            EndRequestError::CommandIdReused { .. } => command_id_reused(),
            EndRequestError::ReservedSignalNotRegistered { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
                "the reserved end request signal is not registered for the workflow",
            ),
            EndRequestError::SignalRefused(refusal) => end_signal_refusal_failure(&refusal),
            EndRequestError::Signal(error) => send_failure(error, site),
            EndRequestError::OutcomeUnknown { source, .. } => source.failure(site),
            EndRequestError::Broker(broker) => broker.failure(site),
        }
    }
}

/// The failure of an end request whose signal was refused. The end request holds
/// the lock of the run, checked its state and is the first one of the run, so
/// only the size of the signal can refuse it: the signal holds the reason.
fn end_signal_refusal_failure(refusal: &SignalRefusal) -> Failure {
    match refusal {
        SignalRefusal::PayloadOverLimit {
            stored_bytes,
            limit_bytes,
        } => Failure::refused(
            RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
            &format!(
                "the end request with its reason is {stored_bytes} stored bytes; the registered \
                 limit of a stored value is {limit_bytes}"
            ),
        ),
        SignalRefusal::RunEnding
        | SignalRefusal::RunEnded { .. }
        | SignalRefusal::RunOfAnotherDefinition { .. }
        | SignalRefusal::NotDeclared
        | SignalRefusal::BufferFull { .. }
        | SignalRefusal::DedupKeyConflict { .. } => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::EndRequestSignalRefused,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The refusal that the state of a workflow run gives to an end request.
fn end_refusal_failure(refusal: EndRequestRefusal, run: RunId) -> Failure {
    let detail = format!("{refusal:?}");
    match refusal {
        EndRequestRefusal::RunOfAnotherDefinition { found } => {
            graph_run_failure(found, "an end request")
        }
        EndRequestRefusal::NotAllowedInState { state } => Failure::refused(
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Workflow(state.state_code()),
            },
            &detail,
        ),
        EndRequestRefusal::RunAlreadyEnded { state, ended_at } => match state.end_kind() {
            Some(end) => Failure::refused(RefusalKind::RunAlreadyEnded { end, ended_at }, &detail),
            None => row_shape_corrupt(),
        },
        EndRequestRefusal::CommandOnOwnRun => {
            Failure::refused(RefusalKind::CommandOnOwnRun, &detail)
        }
        EndRequestRefusal::RequestRecordLostToRetention { .. } => {
            record_lost_to_retention(Some(run), &detail)
        }
    }
}

/// What a task run cancel did, when it did not refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelDone {
    /// The cancel changed the run at `at` (an end, or a stop request).
    Changed { at: chrono::DateTime<chrono::Utc> },
    /// A repeat found the row of its first copy.
    Repeated { at: chrono::DateTime<chrono::Utc> },
    /// A stop was requested already.
    AlreadyStopping { at: chrono::DateTime<chrono::Utc> },
}

/// Splits a cancel outcome into what it did or the refusal that it is.
pub fn cancel_outcome(
    outcome: &CancelTaskRunOutcome,
    run: TaskRunId,
) -> Result<CancelDone, Failure> {
    let detail = format!("{outcome:?}");
    let id = RunId::Task(run);
    match outcome {
        CancelTaskRunOutcome::Cancelled { ended_at, .. } => {
            Ok(CancelDone::Changed { at: *ended_at })
        }
        CancelTaskRunOutcome::CancelRequested {
            stop_requested_at, ..
        } => Ok(CancelDone::Changed {
            at: *stop_requested_at,
        }),
        CancelTaskRunOutcome::AlreadyApplied { applied_at, .. } => {
            Ok(CancelDone::Repeated { at: *applied_at })
        }
        CancelTaskRunOutcome::AlreadyCancelling {
            stop_requested_at, ..
        } => Ok(CancelDone::AlreadyStopping {
            at: *stop_requested_at,
        }),
        CancelTaskRunOutcome::RefusedTaskRunning => Err(Failure::refused(
            RefusalKind::CancelRefusedTaskRunning,
            &detail,
        )),
        CancelTaskRunOutcome::AlreadyEnded { outcome, ended_at } => Err(Failure::refused(
            RefusalKind::RunAlreadyEnded {
                end: *outcome,
                ended_at: *ended_at,
            },
            &detail,
        )),
        CancelTaskRunOutcome::TaskAbsent { reason } => {
            Err(task_absent_failure(*reason, &run.uuid().to_string()))
        }
        CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { workflow_run_id } => {
            Err(Failure::refused(
                RefusalKind::TaskRunIsStepOfWorkflowRun {
                    workflow_run: WorkflowRunId::new(*workflow_run_id),
                },
                &detail,
            ))
        }
        CancelTaskRunOutcome::CommandOnOwnRun => {
            Err(Failure::refused(RefusalKind::CommandOnOwnRun, &detail))
        }
        CancelTaskRunOutcome::CommandIdReused { .. } => Err(command_id_reused()),
        CancelTaskRunOutcome::RequestRecordLostToRetention { .. } => {
            Err(record_lost_to_retention(Some(id), &detail))
        }
        CancelTaskRunOutcome::MissingLeaf { .. } => Err(Failure::refused(
            RefusalKind::Transient(perennial_core_model::catalog::TransientCode::IdRangeNotOpen),
            &detail,
        )),
        CancelTaskRunOutcome::EndLeafNotCovered { leaf_name } => Err(Failure::refused(
            RefusalKind::Deploy(
                perennial_core_model::catalog::DeployCode::DatabasePartitionMissing,
            ),
            &format!(
                "the end partition {leaf_name} of the task run is missing and partition \
                 maintenance does not cover its window"
            ),
        )),
    }
}
