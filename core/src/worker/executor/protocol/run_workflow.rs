//! The workflow node of a task run, as the frames carry it.

use uuid::Uuid;

use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::events::StepNumber;

/// Whether a run is linked to a workflow node. The claim of the run knows it,
/// so the run frames and the span of the run carry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunWorkflow {
    /// A standalone task run not linked to a workflow node.
    NotInWorkflow,
    /// A task run linked to a workflow node.
    InWorkflow {
        /// The workflow run that owns the node.
        workflow_id: Uuid,
        /// The number of the step of the node in that run.
        step_seq: StepNumber,
        /// The root workflow run of the tree of that run.
        root_workflow_id: Uuid,
    },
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
