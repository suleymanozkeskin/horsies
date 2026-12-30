//! How types of this layer stand on the wire.

use perennial_core_model::core::workflow::definition::{
    MAX_WORKFLOW_VERSION, MIN_WORKFLOW_VERSION,
};
use perennial_core_model::wire::scalars::Int;

/// The version of a workflow.
pub type WorkflowVersion = Int<{ MIN_WORKFLOW_VERSION as i64 }, { MAX_WORKFLOW_VERSION as i64 }>;
