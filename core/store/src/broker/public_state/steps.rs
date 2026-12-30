//! The public steps of a workflow run: the answer of `steps` and `step`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::workflow_reads::{
    RemovedTaskRunEnd, StepFailureCode, WorkflowStepKind, WorkflowStepOutcomeRead,
    WorkflowStepRecord, WorkflowStepState,
};
use crate::history::reads::detail::DecodedValue;
use perennial_core_model::catalog::{CancelCause, DeadlineCause, RunEndKind};
use perennial_core_model::core::value_codec::ValueErased;

/// How a step ended. The stored outcome of a failed step also holds the
/// registry id of its error code: it is not a fact of the public outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicStepOutcome {
    /// The step succeeded with a stored output value.
    Succeeded { value: DecodedValue },
    /// The step failed with a declared error code.
    Failed {
        code: String,
        message: Option<String>,
        data: Option<DecodedValue>,
    },
    /// A signal-wait step resolved by a stored signal.
    SignalConsumed {
        signal_seq: i64,
        payload: Option<DecodedValue>,
    },
    /// The step failed with a code that Perennial wrote.
    SystemFailure {
        code: StepFailureCode,
        message: Option<String>,
    },
    /// The work of the step ended cancelled.
    Cancelled { cause: CancelCause },
    /// The work of the step ended at its deadline.
    DeadlinePassed { cause: DeadlineCause },
    /// A child workflow step whose child run ended with an unmet end join.
    EndJoinNotMet {
        not_completed: Vec<String>,
        total: u32,
    },
    /// A child workflow step whose child run ended with an unmet end join whose
    /// stored detail was erased.
    EndJoinNotMetErased { erased: ValueErased },
    /// A graph node that never ran.
    NodeSkipped { node: String },
    /// The parent run ended and left the run of this child step running.
    ChildStepKeptRunning {
        child: Uuid,
        parent_ended_at: DateTime<Utc>,
    },
}

/// One step of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicWorkflowStep {
    pub workflow_run_id: Uuid,
    pub step_seq: i32,
    pub node_id: Option<String>,
    pub kind: WorkflowStepKind,
    pub state: WorkflowStepState,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
    /// The workflow run that a start, a signal or a signal-or-start step
    /// made or signalled.
    pub target_workflow_run_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub recorded_at: DateTime<Utc>,
    pub end: Option<RunEndKind>,
    pub ended_rank: Option<i32>,
    pub remaining_dependencies: Option<i16>,
    pub succeeded_dependencies: Option<i16>,
    pub failed_dependencies: Option<i16>,
    /// How the step ended. `None`: the step has not ended, or it ended with
    /// no value to read (a sleep, a join, a recorded call, a wait).
    pub outcome: Option<PublicStepOutcome>,
}

impl TryFrom<&WorkflowStepOutcomeRead> for PublicStepOutcome {
    /// The outcome has no public form without the removed row.
    type Error = RemovedTaskRunEnd;

    fn try_from(outcome: &WorkflowStepOutcomeRead) -> Result<Self, RemovedTaskRunEnd> {
        Ok(match outcome {
            WorkflowStepOutcomeRead::Succeeded { value } => Self::Succeeded {
                value: value.clone(),
            },
            WorkflowStepOutcomeRead::Failed {
                code,
                message,
                data,
                error_code_id: _,
            } => Self::Failed {
                code: code.clone(),
                message: message.clone(),
                data: data.clone(),
            },
            WorkflowStepOutcomeRead::SignalConsumed {
                signal_seq,
                payload,
            } => Self::SignalConsumed {
                signal_seq: *signal_seq,
                payload: payload.clone(),
            },
            WorkflowStepOutcomeRead::SystemFailure { code, message } => Self::SystemFailure {
                code: *code,
                message: message.clone(),
            },
            WorkflowStepOutcomeRead::Cancelled { cause } => Self::Cancelled { cause: *cause },
            WorkflowStepOutcomeRead::DeadlinePassed { cause } => {
                Self::DeadlinePassed { cause: *cause }
            }
            WorkflowStepOutcomeRead::WorkEndRemoved(end) => return Err(*end),
            WorkflowStepOutcomeRead::EndJoinNotMet {
                not_completed,
                total,
            } => Self::EndJoinNotMet {
                not_completed: not_completed.clone(),
                total: *total,
            },
            WorkflowStepOutcomeRead::EndJoinNotMetErased(erased) => {
                Self::EndJoinNotMetErased { erased: *erased }
            }
            WorkflowStepOutcomeRead::NodeSkipped { node } => {
                Self::NodeSkipped { node: node.clone() }
            }
            WorkflowStepOutcomeRead::ChildStepKeptRunning {
                child,
                parent_ended_at,
            } => Self::ChildStepKeptRunning {
                child: *child,
                parent_ended_at: *parent_ended_at,
            },
        })
    }
}

impl TryFrom<&WorkflowStepRecord> for PublicWorkflowStep {
    /// The step has no public outcome without the removed row.
    type Error = RemovedTaskRunEnd;

    fn try_from(step: &WorkflowStepRecord) -> Result<Self, RemovedTaskRunEnd> {
        let outcome = step.outcome.as_ref().map(PublicStepOutcome::try_from);
        Ok(Self::with_outcome(step, outcome.transpose()?))
    }
}

impl PublicWorkflowStep {
    /// `step` as an item of a list. A list shows how a step ended and not its value, so a
    /// succeeded step whose value was removed is an item with no outcome. Pure.
    ///
    /// Errors: the end of a failed or a cancelled step was removed: nobody knows how the
    /// step ended.
    pub fn listed(step: &WorkflowStepRecord) -> Result<Self, RemovedTaskRunEnd> {
        match (step.state, &step.outcome) {
            (
                WorkflowStepState::Succeeded,
                Some(WorkflowStepOutcomeRead::WorkEndRemoved(_)),
            ) => Ok(Self::with_outcome(step, None)),
            _ => Self::try_from(step),
        }
    }

    fn with_outcome(step: &WorkflowStepRecord, outcome: Option<PublicStepOutcome>) -> Self {
        Self {
            workflow_run_id: step.workflow_run_id,
            step_seq: step.step_seq,
            node_id: step.node_id.clone(),
            kind: step.kind,
            state: step.state,
            task_run_id: step.task_run_id,
            child_workflow_run_id: step.child_workflow_run_id,
            target_workflow_run_id: step.target_workflow_run_id,
            due_at: step.due_at,
            started_at: step.started_at,
            ended_at: step.ended_at,
            recorded_at: step.recorded_at,
            end: step.end,
            ended_rank: step.ended_rank,
            remaining_dependencies: step.remaining_dependencies,
            succeeded_dependencies: step.succeeded_dependencies,
            failed_dependencies: step.failed_dependencies,
            outcome,
        }
    }
}
