//! The graph that a builder gave for one of its check inputs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::check::declared::DeclaredNumber;
use crate::workflow_engine::graph_runtime::GraphBlueprint;

/// A graph blueprint that the builder of a graph version gave for a check
/// input. The client runs the builder; the core checks the blueprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltBlueprint {
    pub workflow_name: String,
    /// The version as the client declares it.
    pub version: DeclaredNumber,
    /// The check input that the builder ran with, in the stored form that a
    /// child start of this graph holds as its static input.
    pub check_input: Vec<u8>,
    pub blueprint: GraphBlueprint,
}
