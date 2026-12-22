//! The step of a workflow run that a log record names: the values of its
//! fields `workflow_run_id` and `step_seq`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tracing::field::DisplayValue;
use uuid::Uuid;

use crate::worker::executor::protocol::RunWorkflow;

/// The step that the attempt of a log record runs. A record about an attempt
/// writes both fields (`workflow_run_id = step.run_field()`,
/// `step_seq = step.seq_field()`), and a task run that is no step leaves both
/// out of the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoggedStep {
    /// The task run is no step of a workflow run.
    NotAStep,
    /// The step at the position `step_seq` of the run `workflow_run_id`.
    Step {
        workflow_run_id: Uuid,
        step_seq: i64,
    },
    /// The claim row names the run `workflow_run_id`, and the task run was not
    /// read: the record names the run and leaves the position out.
    PositionNotRead { workflow_run_id: Uuid },
}

impl LoggedStep {
    /// The step of a stored task run, from its two columns. A task run that
    /// an end hook started names the workflow run whose end started it and no
    /// step position: it is no step. The schema refuses a step position with
    /// no workflow run; such a row names no step here, because a log record
    /// never ends the work that it is about.
    pub fn of_columns(workflow_run_id: Option<Uuid>, step_seq: Option<i32>) -> Self {
        match (workflow_run_id, step_seq) {
            (Some(workflow_run_id), Some(step_seq)) => Self::Step {
                workflow_run_id,
                step_seq: i64::from(step_seq),
            },
            (Some(_) | None, None) | (None, Some(_)) => Self::NotAStep,
        }
    }

    /// The step of a claimed attempt whose task run was not read, from the
    /// column of its claim row.
    pub fn of_claim(workflow_run_id: Option<Uuid>) -> Self {
        match workflow_run_id {
            Some(workflow_run_id) => Self::PositionNotRead { workflow_run_id },
            None => Self::NotAStep,
        }
    }

    /// The value of the field `workflow_run_id`: no value for a task run
    /// that is no step.
    pub fn run_field(self) -> Option<DisplayValue<Uuid>> {
        match self {
            Self::NotAStep => None,
            Self::Step {
                workflow_run_id, ..
            }
            | Self::PositionNotRead { workflow_run_id } => {
                Some(tracing::field::display(workflow_run_id))
            }
        }
    }

    /// The value of the field `step_seq`: no value for a task run that is no
    /// step, or whose position was not read.
    pub fn seq_field(self) -> Option<i64> {
        match self {
            Self::NotAStep | Self::PositionNotRead { .. } => None,
            Self::Step { step_seq, .. } => Some(step_seq),
        }
    }
}

impl From<RunWorkflow> for LoggedStep {
    fn from(workflow: RunWorkflow) -> Self {
        match workflow {
            RunWorkflow::NotInWorkflow => Self::NotAStep,
            RunWorkflow::InWorkflow {
                workflow_id,
                step_seq,
                root_workflow_id: _,
            } => Self::Step {
                workflow_run_id: workflow_id,
                step_seq: i64::from(step_seq.get()),
            },
        }
    }
}
