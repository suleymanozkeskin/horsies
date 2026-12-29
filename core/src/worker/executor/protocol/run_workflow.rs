//! The workflow node of a task run, as the frames carry it.

use uuid::Uuid;

use crate::events::StepNumber;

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
