//! How types of this layer stand on the wire.

use crate::core::workflow::definition::{MAX_WORKFLOW_VERSION, MIN_WORKFLOW_VERSION};
use crate::wire::scalars::Int;

/// The version of a workflow.
pub type WorkflowVersion = Int<{ MIN_WORKFLOW_VERSION as i64 }, { MAX_WORKFLOW_VERSION as i64 }>;
