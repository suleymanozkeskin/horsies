//! The workflow node of a task run, as the frames carry it.

use uuid::Uuid;

/// Non-negative workflow node/step index carried by span attribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowNodeIndex(i32);

impl WorkflowNodeIndex {
    /// Smallest valid node index (0).
    pub const SMALLEST: Self = Self(0);

    /// Raw signed integer value.
    pub fn as_i32(self) -> i32 {
        self.0
    }
}

/// Refusal of a negative [`WorkflowNodeIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("workflow node index must be non-negative, got {0}")]
pub struct NegativeWorkflowNodeIndex(pub i32);

impl TryFrom<i32> for WorkflowNodeIndex {
    type Error = NegativeWorkflowNodeIndex;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        if value < 0 {
            Err(NegativeWorkflowNodeIndex(value))
        } else {
            Ok(Self(value))
        }
    }
}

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
        /// The step number of the node in that run.
        node_index: WorkflowNodeIndex,
        /// The root workflow run of the tree of that run.
        root_workflow_id: Uuid,
    },
}
